import sys
import os
import hashlib
from prt_socket import PRTSocket


def calculate_file_hash(data):
    #calculate MD5 hash of data
    return hashlib.md5(data).hexdigest()


def main():
    #parse arguments
    if len(sys.argv) < 3:
        print("Usage: python server.py <port> <loss_rate>")
        print("Example: python server.py 9999 0.1")
        sys.exit(1)
    
    port = int(sys.argv[1])
    loss_rate = float(sys.argv[2])
    
    print(f"Starting PRT Server on port {port}")
    print(f"Loss rate: {loss_rate * 100}%")
    print("-" * 50)
    
    # Create server socket
    server = PRTSocket(loss_rate=loss_rate)
    server.bind(('', port))
    server.listen()
    
    try:
        while True:
            #accept connection
            conn = server.accept()
            print(f"\nNew connection from {conn.remote_addr}")
            
            #receive file
            data = b''
            chunk_count = 0
            
            while True:
                chunk = conn.recv(4096)
                if len(chunk) == 0:
                    break
                data += chunk
                chunk_count += 1
                
                if chunk_count % 10 == 0:
                    print(f"Received {len(data)} bytes so far...")
            
            #save file
            filename = f"received_file_{conn.remote_addr[1]}.dat"
            with open(filename, 'wb') as f:
                f.write(data)
            
            file_hash = calculate_file_hash(data)
            
            print(f"\nFile received!")
            print(f"  Size: {len(data)} bytes")
            print(f"  MD5 Hash: {file_hash}")
            print(f"  Saved as: {filename}")
            
            #print statistics
            print(f"\nStatistics:")
            print(f"  Packets sent: {conn.stats['packets_sent']}")
            print(f"  Packets received: {conn.stats['packets_received']}")
            print(f"  Retransmissions: {conn.stats['retransmissions']}")
            print(f"  Timeouts: {conn.stats['timeouts']}")
            
            conn.close()
            server = PRTSocket(loss_rate=loss_rate)
            server.bind(('', port))
            server.listen()
            print("Connection closed, waiting for next client...")
    
    except KeyboardInterrupt:
        print("\nShutting down...")
        server.close()


if __name__ == '__main__':
    main()