#!/usr/bin/env python3

import socket, sys
from asterisk.agi import AGI

def handle_call(agi):
    try:
        agi.verbose("Playing welcome message...")
        agi.stream_file('welcome')  # Assumes 'welcome.gsm' or 'welcome.wav' is in /var/lib/asterisk/sounds/
        agi.verbose("Finished playing welcome message.")
    except Exception as e:
        agi.verbose(f"Error in AGI script: {e}")

def main():
    # Create a TCP socket
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(('0.0.0.0', 4573))  # Listen on all interfaces, port 4573
    server_socket.listen(5)
    print("FastAGI server listening on port 4573...")

    while True:
        try:
            conn, addr = server_socket.accept()
            print(f"Connection from {addr}")
            agi = AGI(stdin=conn.makefile('r'), stdout=conn.makefile('w'), stderr=sys.stderr)
            handle_call(agi)
            conn.close()
        except Exception as e:
            print(f"Server error: {e}")

if __name__ == '__main__':
    main()