#!/usr/bin/env python3
"""
Process (client) for centralized mutual exclusion example.
Usage: python3 process.py PID [COORD_HOST] [COORD_PORT]
Ex: python3 process.py P1 127.0.0.1 10000
"""
import socket
import threading
import json
import time
import sys
import random

KEY = b"minha_chave_simples"  # mesma chave do coordenador


def xor_encrypt(data_bytes: bytes, key: bytes) -> bytes:
    out = bytearray(len(data_bytes))
    klen = len(key)
    for i, b in enumerate(data_bytes):
        out[i] = b ^ key[i % klen]
    return bytes(out)


def xor_decrypt(cipher_bytes: bytes, key: bytes) -> bytes:
    return xor_encrypt(cipher_bytes, key)


def send_message(sock: socket.socket, msg: dict):
    payload = json.dumps(msg).encode('utf-8')
    payload_enc = xor_encrypt(payload, KEY)
    length = len(payload_enc).to_bytes(4, 'big')
    sock.sendall(length + payload_enc)


def recv_message(sock: socket.socket):
    length_bytes = recv_all(sock, 4)
    if not length_bytes:
        return None
    length = int.from_bytes(length_bytes, 'big')
    payload_enc = recv_all(sock, length)
    if not payload_enc:
        return None
    payload_json = xor_decrypt(payload_enc, KEY).decode('utf-8')
    return json.loads(payload_json)


def recv_all(sock: socket.socket, n):
    data = bytearray()
    while len(data) < n:
        packet = sock.recv(n - len(data))
        if not packet:
            return None
        data.extend(packet)
    return bytes(data)


class ProcessClient:
    def __init__(self, pid, coord_host='127.0.0.1', coord_port=10000):
        self.pid = pid
        self.coord_host = coord_host
        self.coord_port = coord_port
        self.sock = None
        self.running = True
        self.granted = threading.Event()

    def connect(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.connect((self.coord_host, self.coord_port))
        # start listener thread
        threading.Thread(target=self.listen_thread, daemon=True).start()

    def listen_thread(self):
        try:
            while self.running:
                msg = recv_message(self.sock)
                if msg is None:
                    break
                mtype = msg.get("type")
                print(f"[{self.pid}] Recebido {mtype}")
                if mtype == "GRANT":
                    self.granted.set()
                # ACKs são ignorados aqui
        except (ConnectionResetError, BrokenPipeError):
            pass

    def request_cs(self):
        print(f"[{self.pid}] Enviando REQUEST")
        send_message(self.sock, {"type": "REQUEST", "pid": self.pid})

    def release_cs(self):
        print(f"[{self.pid}] Enviando RELEASE")
        send_message(self.sock, {"type": "RELEASE", "pid": self.pid})

    def run_protocol_once(self):
        # pedir acesso
        self.granted.clear()
        self.request_cs()
        # aguardar GRANT (com timeout para não travar indefinidamente)
        granted = self.granted.wait(timeout=30)
        if not granted:
            print(f"[{self.pid}] Timeout aguardando GRANT")
            return
        # entrou na seção crítica
        print(f"[{self.pid}] ---> ENTROU na seção crítica")
        # simula trabalho / seção crítica
        time.sleep(2 + random.random() * 3)
        print(f"[{self.pid}] <--- SAINDO da seção crítica")
        self.release_cs()

    def close(self):
        self.running = False
        try:
            self.sock.close()
        except:
            pass


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Uso: python3 process.py PID [COORD_HOST] [COORD_PORT]")
        sys.exit(1)
    pid = sys.argv[1]
    host = sys.argv[2] if len(sys.argv) >= 3 else '127.0.0.1'
    port = int(sys.argv[3]) if len(sys.argv) >= 4 else 10000
    client = ProcessClient(pid, host, port)
    client.connect()
    try:
        # exemplo: repete o protocolo 3 vezes com intervalo aleatório
        for i in range(3):
            time.sleep(random.random() * 4)
            client.run_protocol_once()
        print(f"[{pid}] Trabalho terminado. Fechando conexão.")
    except KeyboardInterrupt:
        pass
    finally:
        client.close()
