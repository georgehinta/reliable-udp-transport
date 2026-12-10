import socket
import threading
import time
import random
from collections import deque
from prt_packet import (PRTPacket, FLAG_SYN, FLAG_ACK, FLAG_FIN, FLAG_DATA, MAX_PAYLOAD_SIZE, INITIAL_WINDOW_SIZE, MAX_WINDOW_SIZE, TIMEOUT_MULTIPLIER, UnreliableChannel)


#connection states
STATE_CLOSED = 0
STATE_LISTEN = 1
STATE_SYN_SENT = 2
STATE_SYN_RECEIVED = 3
STATE_ESTABLISHED = 4
STATE_FIN_WAIT = 5
STATE_CLOSE_WAIT = 6
STATE_CLOSING = 7


class PRTSocket:
    #implements connection-oriented reliable transport over UDP
    
    def __init__(self, loss_rate=0.0, corruption_rate=0.0):

        #underlying UDP socket
        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_socket.settimeout(0.1) #100ms timeout for non blocking recv
        
        #connection state
        self.state = STATE_CLOSED
        self.conn_id = random.randint(1000, 9999)
        self.local_addr = None
        self.remote_addr = None
        
        #sequence numbers
        self.seq_num = random.randint(0, 1000)  #our sequence number
        self.ack_num = 0 #expected sequence from peer
        
        #send window
        self.send_base = self.seq_num #oldest unacknowledged packet
        self.next_seq_num = self.seq_num #next sequence to send
        self.send_buffer = {} # {seq_num: (packet, timestamp)}
        
        #receive buffer
        self.recv_buffer = deque()
        self.recv_window_size = 128 #buffer size in packets
        self.rwnd = self.recv_window_size
        self.peer_rwnd = self.recv_window_size
                
        #congestion control
        self.cwnd = float(INITIAL_WINDOW_SIZE) #start with 4 packets, slow start
        self.ssthresh = 16 #slow start threshold
        
        #timers and RTT
        self.rtt_estimate = 1.0 #estimated RTT in seconds
        self.rtt_dev = 0.5 # RTT deviation
        self.timeout = 2.0 #retransmission timeout
        
        #threading
        self.fin_ack = threading.Event()
        self.syn_ack = None
        self.running = False
        self.recv_thread = None
        self.timer_thread = None
        self.lock = threading.Lock()
        
        #statistics for analysis
        self.stats = {
            'packets_sent': 0,
            'packets_received': 0,
            'retransmissions': 0,
            'timeouts': 0,
            'cwnd_history': [], # (time, cwnd) tuples
            'rwnd_history': []  # (time, rwnd) tuples
        }
        
        #unreliable channel simulation
        self.channel = UnreliableChannel(loss_rate, corruption_rate)
    
    def bind(self, address): #bind socket to address

        self.local_addr = address
        self.udp_socket.bind(address)
        print(f"Bound to {address}")
    
    def listen(self): #put socket in listening state

        self.state = STATE_LISTEN
        self.running = True
        self._start_threads()
        print(f"Listening on {self.local_addr}")
    
    def accept(self): #accept incoming connection

        print("Waiting for connection...")
        #wait for connection to be established
        while self.state not in (STATE_ESTABLISHED, STATE_CLOSE_WAIT):
            time.sleep(0.1)
        print(f"New connection from {self.remote_addr}")
        return self
    
    def connect(self, address): #connect to remote address

        self.remote_addr = (socket.gethostbyname(address[0]), address[1])
        self.udp_socket.bind(('', 0))
        self.state = STATE_SYN_SENT
        self.running = True
        self._start_threads()
        
        #send SYN
        syn_packet = PRTPacket(
            seq_num=self.seq_num,
            ack_num=0,
            conn_id=self.conn_id,
            timestamp=int(time.time() * 1000) % (2**32),
            flags=FLAG_SYN,
            rwnd=self.rwnd
        )
        self._send_packet(syn_packet)
        print(f"Sent SYN to {address}, waiting for SYN-ACK...")
        
        #wait for SYN-ACK, with timeout
        start_time = time.monotonic()
        last_syn = start_time
        while self.state != STATE_ESTABLISHED:
            if time.monotonic() - start_time > 10:
                raise TimeoutError("Connection timeout")
            if time.monotonic() - last_syn >= 0.25:
                self._send_packet(syn_packet)
                last_syn = time.monotonic()
            time.sleep(0.1)
        
        print(f"Connection established with {address}")
    
    def send(self, data): #send data, may block if window is full
        if self.state != STATE_ESTABLISHED:
            raise ConnectionError("Not connected")
        
        #split data into chunks
        packets_needed = (len(data) + MAX_PAYLOAD_SIZE - 1) // MAX_PAYLOAD_SIZE
        if self.next_seq_num + packets_needed + 1 > 65535:
            raise ValueError('Transfer exceeds the 16-bit sequence space')
        offset = 0
        while offset < len(data):
            chunk = data[offset:offset + MAX_PAYLOAD_SIZE]
            
            #wait if send window is full
            deadline = time.monotonic() + 30
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError('Send window stalled')
                with self.lock:
                    effective_window = min(self.cwnd, self.peer_rwnd)
                    in_flight = self.next_seq_num - self.send_base
                    
                    if in_flight < effective_window:
                        break

                time.sleep(0.01)
            
            #send packet
            with self.lock:
                packet = PRTPacket(
                    seq_num=self.next_seq_num,
                    ack_num=self.ack_num,
                    conn_id=self.conn_id,
                    timestamp=int(time.time() * 1000) % (2**32),
                    flags=FLAG_DATA | FLAG_ACK,
                    rwnd=self.rwnd,
                    payload=chunk
                )
                
                self._send_packet(packet)
                self.send_buffer[self.next_seq_num] = (packet, time.time())
                self.next_seq_num += 1
            
            offset += len(chunk)

        last_base = self.send_base
        deadline = time.monotonic() + 30
        while self.send_buffer:
            if self.send_base != last_base:
                last_base = self.send_base
                deadline = time.monotonic() + 30
            if time.monotonic() >= deadline:
                raise TimeoutError('Timed out waiting for delivery')
            time.sleep(0.01)
    
    def recv(self, max_bytes=4096): #receive data
        while True:
            with self.lock:
                #if connection is finished and no buffered data left we get EOF
                if self.state in (STATE_CLOSED, STATE_FIN_WAIT, STATE_CLOSE_WAIT, STATE_CLOSING) \
                        and len(self.recv_buffer) == 0:
                    return b''

                #only these states are valid for receiving data, draining buffer
                if self.state not in (STATE_ESTABLISHED, STATE_FIN_WAIT, STATE_CLOSE_WAIT, STATE_CLOSING, STATE_CLOSED):
                    raise ConnectionError("Not connected")

                #if we have data buffered, return up to max_bytes
                if len(self.recv_buffer) > 0:
                    data = b''
                    while len(data) < max_bytes and len(self.recv_buffer) > 0:
                        chunk = self.recv_buffer.popleft()
                        available = max_bytes - len(data)
                        data += chunk[:available]
                        if len(chunk) > available:
                            self.recv_buffer.appendleft(chunk[available:])
                    return data

            #no data yet, if socket is no longer running, treat as EOF
            if not self.running:
                return b''

            time.sleep(0.01)


    
    def close(self): #close connection

        if self.state == STATE_ESTABLISHED:
            #send FIN
            fin_packet = PRTPacket(
                seq_num=self.next_seq_num,
                ack_num=self.ack_num,
                conn_id=self.conn_id,
                timestamp=int(time.time() * 1000) % (2**32),
                flags=FLAG_FIN | FLAG_ACK,
                rwnd=self.rwnd
            )
            self.state = STATE_FIN_WAIT
            for attempt in range(12):
                self._send_packet(fin_packet)
                if self.fin_ack.wait(0.25):
                    break
        
        #wait a bit for final packets
        time.sleep(0.5)
        
        self.running = False
        if self.recv_thread:
            self.recv_thread.join(timeout=1)
        if self.timer_thread:
            self.timer_thread.join(timeout=1)
        
        teardown_failed = self.state == STATE_FIN_WAIT and not self.fin_ack.is_set()
        self.udp_socket.close()
        self.state = STATE_CLOSED
        print("Connection closed")
        if teardown_failed:
            raise TimeoutError("Close acknowledgment timed out")
    
    def _send_packet(self, packet): #send packet through unreliable channel

        data = packet.serialize()
        
        #simulate unreliability
        if self.channel.should_drop():
            print(f"Dropped packet seq={packet.seq_num}")
            return
        
        if self.channel.should_corrupt():
            print(f"Corrupted packet seq={packet.seq_num}")
            data = self.channel.corrupt_packet(data)
        
        #send via UDP
        try:
            self.udp_socket.sendto(data, self.remote_addr)
            self.stats['packets_sent'] += 1
        except Exception as e:
            print(f"Send error: {e}")
    
    def _start_threads(self): #start receiver and timer threads

        self.recv_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.recv_thread.start()
        
        self.timer_thread = threading.Thread(target=self._timer_loop, daemon=True)
        self.timer_thread.start()
    
    def _receive_loop(self): #background thread to receive packets
    
        while self.running:
            try:
                data, addr = self.udp_socket.recvfrom(4096)
                packet = PRTPacket.deserialize(data)
                
                if packet is None:
                    print("Received corrupted packet (checksum failed)")
                    continue
                
                self.stats['packets_received'] += 1
                self._handle_packet(packet, addr)
                
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    print(f"Receive error: {e}")
    
    def _handle_packet(self, packet, addr): #handle received packet based on state

        with self.lock:

            if self.state != STATE_LISTEN and (addr != self.remote_addr or packet.conn_id != self.conn_id):
                return
            #update peer window
            self.peer_rwnd = packet.rwnd
            
            if self.state == STATE_LISTEN and packet.has_flag(FLAG_SYN):
                #received SYN, send SYN-ACK
                self._handle_syn(packet, addr)
            
            elif self.state == STATE_SYN_RECEIVED and packet.flags == FLAG_SYN:
                self._send_packet(self.syn_ack)
            elif self.state == STATE_SYN_RECEIVED and packet.has_flag(FLAG_ACK) and packet.ack_num == self.seq_num:
                #received ACK, complete handshake
                print("Received ACK, connection established")
                self.state = STATE_ESTABLISHED
            
            elif self.state == STATE_SYN_SENT and packet.flags == (FLAG_SYN | FLAG_ACK):
                #received SYN-ACK, send ACK
                self._handle_syn_ack(packet)
            
            if self.state == STATE_ESTABLISHED and not packet.has_flag(FLAG_SYN):
                #this includes both pure ACK packets AND DATA+ACK packets
                if packet.has_flag(FLAG_ACK):
                    self._handle_ack(packet)
                
                #handle data if present
                if packet.has_flag(FLAG_DATA):
                    self._handle_data(packet)
                
                #handle connection teardown
                if packet.has_flag(FLAG_FIN):
                    self._handle_fin(packet)
            
            elif self.state == STATE_FIN_WAIT:
                #handle packets during connection teardown
                if packet.flags == FLAG_ACK and packet.ack_num == self.next_seq_num + 1:
                    self.fin_ack.set()
                    print("Received FIN-ACK")
                if packet.has_flag(FLAG_FIN):
                    self._handle_fin(packet)
    
            elif self.state == STATE_CLOSE_WAIT and packet.has_flag(FLAG_FIN):
                self._handle_fin(packet)

    def _handle_syn(self, packet, addr): #handle incoming SYN on server side
        print(f"Received SYN from {addr}")
        
        self.remote_addr = addr
        self.conn_id = packet.conn_id
        self.ack_num = packet.seq_num + 1
        self.state = STATE_SYN_RECEIVED
        
        #send SYN-ACK
        syn_ack = PRTPacket(
            seq_num=self.seq_num,
            ack_num=self.ack_num,
            conn_id=self.conn_id,
            timestamp=int(time.time() * 1000) % (2**32),
            flags=FLAG_SYN | FLAG_ACK,
            rwnd=self.rwnd
        )

        self.syn_ack = syn_ack
        self._send_packet(syn_ack)
        self.seq_num += 1
        self.send_base = self.seq_num
        self.next_seq_num = self.seq_num
        print(f"Sent SYN-ACK to {addr}")
        
    
    def _handle_syn_ack(self, packet): #handle SYN-ACK on client side

        print("Received SYN-ACK")
        self.ack_num = packet.seq_num + 1
        
        #send ACK
        ack_packet = PRTPacket(
            seq_num=self.seq_num,
            ack_num=self.ack_num,
            conn_id=self.conn_id,
            timestamp=int(time.time() * 1000) % (2**32),
            flags=FLAG_ACK,
            rwnd=self.rwnd
        )

        self._send_packet(ack_packet)
        self.seq_num += 1
        self.send_base = self.seq_num
        self.next_seq_num = self.seq_num
        
        self.state = STATE_ESTABLISHED
        print("Sent ACK, connection established")
    
    def _handle_ack(self, packet):#handle ACK packet, can be pure ACK or DATA+ACK

        ack_num = packet.ack_num
        
        if self.send_base < ack_num <= self.next_seq_num:
            #new ACK, then update window
            num_acked = ack_num - self.send_base
            
            #remove acked packets from buffer
            for seq in range(self.send_base, ack_num):
                if seq in self.send_buffer:
                    #update RTT estimate
                    sent_time = self.send_buffer[seq][1]
                    rtt = time.time() - sent_time
                    self._update_rtt(rtt)
                    del self.send_buffer[seq]
            
            self.send_base = ack_num
            
            #update congestion window
            self._update_cwnd(num_acked)
            
            #record stats
            self.stats['cwnd_history'].append((time.time(), self.cwnd))
    
    def _handle_data(self, packet):

        if packet.seq_num == self.ack_num:
            self.recv_buffer.append(packet.payload)
            self.ack_num += 1

            #compute advertised receive window in packets
            window = self.recv_window_size - len(self.recv_buffer)
            if window < 1:
                window = 1 

            #send ACK for in-order packet
            ack_packet = PRTPacket(
                seq_num=self.next_seq_num,
                ack_num=self.ack_num,
                conn_id=self.conn_id,
                timestamp=int(time.time() * 1000) % (2**32),
                flags=FLAG_ACK,
                rwnd=window
            )

            self._send_packet(ack_packet)

            #record stats
            self.stats['rwnd_history'].append((time.time(), window))
        
        else:
            #this helps sender detect loss faster, enables fast retransmit in TCP
            #for go-back-n, duplicate ACKs signal to sender that packets are missing
            print(f"Out-of-order packet: got seq={packet.seq_num}, expected={self.ack_num}")
            
            window = self.recv_window_size - len(self.recv_buffer)
            if window < 1:
                window = 1
            
            #send duplicate ACK
            dup_ack = PRTPacket(
                seq_num=self.next_seq_num,
                ack_num=self.ack_num,
                conn_id=self.conn_id,
                timestamp=int(time.time() * 1000) % (2**32),
                flags=FLAG_ACK,
                rwnd=window
            )
            self._send_packet(dup_ack)



    
    def _handle_fin(self, packet):
 
        if packet.seq_num != self.ack_num:
            return
        print("Received FIN")
        self.state = STATE_CLOSE_WAIT
        
        #send ACK
        ack_packet = PRTPacket(
            seq_num=self.next_seq_num,
            ack_num=packet.seq_num + 1,
            conn_id=self.conn_id,
            timestamp=int(time.time() * 1000) % (2**32),
            flags=FLAG_ACK,
            rwnd=self.rwnd
        )

        self._send_packet(ack_packet)
    
    def _update_rtt(self, rtt_sample):
        #update RTT estimate using exponential moving average

        alpha = 0.125
        beta = 0.25
        
        self.rtt_estimate = (1 - alpha) * self.rtt_estimate + alpha * rtt_sample
        self.rtt_dev = (1 - beta) * self.rtt_dev + beta * abs(rtt_sample - self.rtt_estimate)
        self.timeout = self.rtt_estimate + 4 * self.rtt_dev
    
    def _update_cwnd(self, num_acked):
  
        if self.cwnd < self.ssthresh:
            #slow start: exponential growth
            self.cwnd += num_acked
        else:
            #congestion avoidance: linear growth
            self.cwnd += num_acked / self.cwnd
        
        #cap at maximum
        self.cwnd = min(self.cwnd, MAX_WINDOW_SIZE)
    
    def _timer_loop(self): #background thread for timeout detection
        while self.running:
            time.sleep(0.1)
            
            if self.state != STATE_ESTABLISHED:
                continue
            
            with self.lock:
                #check for timeout on oldest unacked packet
                if len(self.send_buffer) > 0:
                    oldest_seq = self.send_base
                    if oldest_seq in self.send_buffer:
                        sent_time = self.send_buffer[oldest_seq][1]
                        if time.time() - sent_time > self.timeout:
                            self._handle_timeout()
    
    def _handle_timeout(self):

        print(f"Timeout! Retransmitting from seq={self.send_base}")
        self.stats['timeouts'] += 1
        
        #congestion control
        self.ssthresh = max(self.cwnd / 2, 1)
        self.cwnd = 1
        
        #record CWND drop on timeout for visualization
        self.stats['cwnd_history'].append((time.time(), self.cwnd))
        
        #retransmit all unacked packets
        for seq in range(self.send_base, self.next_seq_num):
            if seq in self.send_buffer:
                packet, _ = self.send_buffer[seq]
                self._send_packet(packet)
                self.send_buffer[seq] = (packet, time.time())
                self.stats['retransmissions'] += 1