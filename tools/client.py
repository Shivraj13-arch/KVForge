#!/usr/bin/env python3
import argparse
import socket

p = argparse.ArgumentParser(description='KVForge interactive TCP client')
p.add_argument('--port', type=int, default=6380)
a = p.parse_args()
try:
    with socket.create_connection(('127.0.0.1', a.port), timeout=5) as s, s.makefile('rb') as f:
        print('Connected. Try SET name Shivraj, GET name, STATS, QUIT.')
        while True:
            try: line = input('kvforge> ').strip()
            except (EOFError, KeyboardInterrupt): break
            if not line: continue
            s.sendall((line+'\n').encode())
            reply = f.readline().decode().rstrip('\r\n')
            if not reply: print('Connection closed'); break
            print(reply)
            if line.upper() == 'QUIT': break
except OSError as e: print(f'Connection error: {e}. Start server first.')
