import sys
import os
import time
import hashlib
from prt_socket import PRTSocket


def calculate_file_hash(data):
    #return the hex MD5 digest for a block of bytes
    #used for quick sanity check that the data the server receives matches what the client sent.
    return hashlib.md5(data).hexdigest()

"""
def create_test_file(filename, size_mb):
     # create a test file of given size
     size_bytes = size_mb * 1024 * 1024
     data = os.urandom(size_bytes)
    
     with open(filename, 'wb') as f:
         f.write(data)
    
     return data
"""

#create a test file of given size
def create_test_file(filename, size_mb):
   
    # convert MB to bytes and ensure its an integer
    size_bytes = int(size_mb * 1024 * 1024)
    data = os.urandom(size_bytes)
    
    with open(filename, 'wb') as f:
        f.write(data)
    
    return data


#parse arguments, generate test file, send it over PRT, record statistics
def main():

    if len(sys.argv) < 5:
        print("Usage: python client.py <server_ip> <server_port> <file_size_MB> <loss_rate>")
        print("Example: python client.py localhost 9999 1 0.1")
        sys.exit(1)
    
    server_ip = sys.argv[1]
    server_port = int(sys.argv[2])
    file_size_mb = float(sys.argv[3])
    loss_rate = float(sys.argv[4])
    
    print(f"PRT Client")
    print(f"Server: {server_ip}:{server_port}")
    print(f"File size: {file_size_mb} MB")
    print(f"Loss rate: {loss_rate * 100}%")
    print("-" * 50)
    
    #creat\ing the  test file
    filename = f"test_file_{file_size_mb}MB.dat"
    print(f"\nCreating test file: {filename}")
    data = create_test_file(filename, file_size_mb)
    file_hash = calculate_file_hash(data)
    print(f"File MD5 hash: {file_hash}")
    
    #creating the client socket
    client = PRTSocket(loss_rate=loss_rate)
    
    try:
        #connect to server
        print(f"\nConnecting to {server_ip}:{server_port}...")
        client.connect((server_ip, server_port))
        
        #send file
        print(f"Sending file ({len(data)} bytes)...")
        start_time = time.time()
        
        client.send(data)
        
        end_time = time.time()
        duration = end_time - start_time
        throughput = (len(data) * 8) / (duration * 1024 * 1024)  # Mbps
        
        print(f"\nFile sent successfully!")
        print(f"    Duration: {duration:.2f} seconds")
        print(f"    Throughput: {throughput:.2f} Mbps")
        
        print(f"\nStatistics:")
        print(f"    Packets sent: {client.stats['packets_sent']}")
        print(f"    Packets received: {client.stats['packets_received']}")
        print(f"    Retransmissions: {client.stats['retransmissions']}")
        print(f"    Timeouts: {client.stats['timeouts']}")
        
        #save stats for analysis
        save_stats(client, filename + "_stats.txt", duration, throughput)
        
        client.close() #close connection
        print("\nConnection closed")
    
    except Exception as e:
        print(f"\nError: {e}")
        if client.running:
            client.close()
        sys.exit(1)

#save statistics to file for later analysis
def save_stats(client, filename, duration, throughput):

    with open(filename, 'w') as f:
        f.write(f"Transfer Statistics\n")
        f.write(f"=" * 50 + "\n")
        f.write(f"Duration: {duration:.2f} seconds\n")
        f.write(f"Throughput: {throughput:.2f} Mbps\n")
        f.write(f"Packets sent: {client.stats['packets_sent']}\n")
        f.write(f"Packets received: {client.stats['packets_received']}\n")
        f.write(f"Retransmissions: {client.stats['retransmissions']}\n")
        f.write(f"Timeouts: {client.stats['timeouts']}\n")
        f.write(f"\nCongestion Window History (time, cwnd):\n")
        for t, cwnd in client.stats['cwnd_history']:
            f.write(f"{t:.3f}, {cwnd:.2f}\n")


if __name__ == '__main__':
    main()