import struct
import random

#packet header format
#format string: '!HHIIBBHH' means:
# H = unsigned short (2 bytes) - seq_num
# H = unsigned short (2 bytes) - ack_num  
# I = unsigned int (4 bytes) - connection ID
# I = unsigned int (4 bytes) - timestamp, for RTT calculation
# B = unsigned char (1 byte) - flags
# B = unsigned char (1 byte) - reserved
# H = unsigned short (2 bytes) - rwnd (receiver window)
# H = unsigned short (2 bytes) - checksum

HEADER_SIZE = 18  #total header size in bytes
HEADER_FORMAT = '!HHIIBBHH'

#flag definitions
FLAG_SYN = 0x01  # 0000 0001 - Synchronize
FLAG_ACK = 0x02  # 0000 0010 - Acknowledgment
FLAG_FIN = 0x04  # 0000 0100 - Finish
FLAG_DATA = 0x08 # 0000 1000 - Data packet

#protocol constants
MAX_PAYLOAD_SIZE = 1400 # maximum data in one packet in bytes
MAX_PACKET_SIZE = HEADER_SIZE + MAX_PAYLOAD_SIZE
INITIAL_WINDOW_SIZE = 4 #start with 4 packets
MAX_WINDOW_SIZE = 64 #maximum window size
TIMEOUT_MULTIPLIER = 2.0  # RTO = RTT * multiplier

#represents a single PRT packet
class PRTPacket:
    
    def __init__(self, seq_num=0, ack_num=0, conn_id=0, timestamp=0, 
                 flags=0, rwnd=0, payload=b''):
        self.seq_num = seq_num
        self.ack_num = ack_num
        self.conn_id = conn_id
        self.timestamp = timestamp
        self.flags = flags
        self.reserved = 0
        self.rwnd = rwnd
        self.payload = payload
        self.checksum = 0
    
    def set_flag(self, flag): #set a specific flag
        self.flags |= flag
    
    def has_flag(self, flag): #check if a specific flag is set
        return (self.flags & flag) != 0
    
    #calculate the 16-bit checksum over header and payload
    def calculate_checksum(self):
        
        #combine header and payload
        data = struct.pack(HEADER_FORMAT, 
                          self.seq_num, self.ack_num, 
                          self.conn_id, self.timestamp,
                          self.flags, self.reserved,
                          self.rwnd, 0) + self.payload  # checksum is 0 initially
        
        #calculate checksum
        checksum = 0
        for i in range(0, len(data), 2):
            if i + 1 < len(data):
                word = (data[i] << 8) + data[i + 1]
            else:
                word = data[i] << 8
            checksum += word
            checksum = (checksum & 0xFFFF) + (checksum >> 16)
        
        return ~checksum & 0xFFFF
    
    def serialize(self): #convert packet to bytes for transmission

        self.checksum = self.calculate_checksum()
        header = struct.pack(HEADER_FORMAT,
                           self.seq_num, self.ack_num,
                           self.conn_id, self.timestamp,
                           self.flags, self.reserved,
                           self.rwnd, self.checksum)
        return header + self.payload
    
    @staticmethod
    def deserialize(data): #creating packet from received bytes
        if len(data) < HEADER_SIZE:
            return None
        
        header = struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])
        packet = PRTPacket(
            seq_num=header[0],
            ack_num=header[1],
            conn_id=header[2],
            timestamp=header[3],
            flags=header[4],
            rwnd=header[6]
        )
        packet.checksum = header[7]
        packet.payload = data[HEADER_SIZE:]
        
        #verify checksum
        calculated = packet.calculate_checksum()
        if calculated != packet.checksum:
            return None #corrupted packet
        
        return packet
    
    def __str__(self): #string representation for debugging

        flags_str = []
        if self.has_flag(FLAG_SYN): flags_str.append('SYN')
        if self.has_flag(FLAG_ACK): flags_str.append('ACK')
        if self.has_flag(FLAG_FIN): flags_str.append('FIN')
        if self.has_flag(FLAG_DATA): flags_str.append('DATA')
        
        return (f"PRTPacket(seq={self.seq_num}, ack={self.ack_num}, "
                f"flags={','.join(flags_str)}, rwnd={self.rwnd}, "
                f"payload_len={len(self.payload)})")


#unreliable channel simulation
class UnreliableChannel:
    #simulates network unreliability for testing
    
    def __init__(self, loss_rate=0.0, corruption_rate=0.0, delay_range=(0, 0)):
        self.loss_rate = loss_rate
        self.corruption_rate = corruption_rate
        self.delay_range = delay_range
    
    def should_drop(self): #returns true if packet should be dropped
        return random.random() < self.loss_rate
    
    def should_corrupt(self): #returns true if packet should be corrupted
        return random.random() < self.corruption_rate
    
    def corrupt_packet(self, data): #introduce random bit error in packet
    
        if len(data) == 0:
            return data
        
        data_list = bytearray(data)
        #flip a random byte
        idx = random.randint(0, len(data_list) - 1)
        data_list[idx] ^= 0xFF
        return bytes(data_list)
    
    def get_delay(self): #get random delay in seconds

        if self.delay_range[1] > 0:
            return random.uniform(self.delay_range[0], self.delay_range[1])
        return 0