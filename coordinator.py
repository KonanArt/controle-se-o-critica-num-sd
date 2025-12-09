#!/usr/bin/env python3
"""
Coordinator (centralized algorithm) for critical section control.
Usage: python3 coordinator.py [HOST] [PORT]
Default HOST=0.0.0.0 PORT=10000
"""
import socket
import threading
import json
import sys
from queue import Queue

# --- Simple XOR cipher functions (educacional, NÃO-SEGURO em produção) ---
KEY = b"minha_chave_simples"  # chave compartilhada entre processos e coordenador


def xor_encrypt(data_bytes: bytes, key: bytes) -> bytes:
    """XOR every byte with key repeated. Simple symmetric cipher."""
    out = bytearray(len(data_bytes))
    klen = len(key)
    for i, b in enumerate(data_bytes):
        out[i] = b ^ key[i % klen]
    return bytes(out)


def xor_decrypt(cipher_bytes: bytes, key: bytes) -> bytes:
    """XOR is symmetric."""
    return xor_encrypt(cipher_bytes, key)

# --- Coordinator implementation ---


class Coordinator:
    def __init__(self, host='0.0.0.0', port=10000):
        self.host = host
        self.port = port
        self.server = None
        self.lock = threading.Lock()
        self.queue = Queue()           # queue de PIDs esperando
        self.in_cs = None              # PID que está na seção crítica
        self.client_sockets = {}       # pid -> socket (to send grant)
        self.running = True

    def start(self):
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.bind((self.host, self.port))
        self.server.listen(10)
        print(f"[Coord] Escutando em {self.host}:{self.port}")
        accept_thread = threading.Thread(target=self.accept_loop, daemon=True)
        accept_thread.start()
        try:
            while True:
                cmd = input().strip().lower()
                if cmd in ('quit', 'exit'):
                    print("[Coord] Encerrando...")
                    self.running = False
                    self.server.close()
                    break
        except KeyboardInterrupt:
            print("\n[Coord] Interrompido, encerrando.")
            self.running = False
            self.server.close()

    def accept_loop(self):
        while self.running:
            try:
                conn, addr = self.server.accept()
                threading.Thread(target=self.handle_client,
                                 args=(conn, addr), daemon=True).start()
            except OSError:
                break

    def handle_client(self, conn: socket.socket, addr):
        # Cada cliente se identifica enviando o pid na primeira mensagem
        try:
            while True:
                # protocolo: cada mensagem começa com 4 bytes big-endian length
                length_bytes = recv_all(conn, 4)
                if not length_bytes:
                    break
                length = int.from_bytes(length_bytes, 'big')
                payload_enc = recv_all(conn, length)
                if not payload_enc:
                    break
                payload_json = xor_decrypt(payload_enc, KEY).decode('utf-8')
                msg = json.loads(payload_json)
                msg_type = msg.get("type")
                pid = msg.get("pid")
                # registra socket do pid (para enviar GRANT depois)
                if pid:
                    self.client_sockets[pid] = conn
                print(f"[Coord] Recebido {msg_type} de {pid} (addr={addr})")
                if msg_type == "REQUEST":
                    self.on_request(pid)
                    self.send_ack(conn)
                elif msg_type == "RELEASE":
                    self.on_release(pid)
                    self.send_ack(conn)
                else:
                    # ignorar ou enviar ACK
                    self.send_ack(conn)
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            # remove socket de client_sockets caso esteja presente
            for k, v in list(self.client_sockets.items()):
                if v is conn:
                    print(f"[Coord] Cliente {k} desconectado.")
                    del self.client_sockets[k]
            try:
                conn.close()
            except:
                pass

    def on_request(self, pid):
        with self.lock:
            # se ninguem na seção crítica -> concede; senão fila
            if self.in_cs is None:
                self.in_cs = pid
                print(f"[Coord] Concedendo GRANT a {pid}")
                self.send_grant(pid)
            else:
                print(f"[Coord] Adicionando {pid} à fila")
                self.queue.put(pid)

    def on_release(self, pid):
        with self.lock:
            if self.in_cs == pid:
                print(f"[Coord] {pid} liberou a seção crítica")
                self.in_cs = None
                # se houver processos na fila, remove e concede ao próximo
                if not self.queue.empty():
                    next_pid = self.queue.get()
                    self.in_cs = next_pid
                    print(f"[Coord] Concedendo GRANT a {next_pid} (da fila)")
                    self.send_grant(next_pid)
            else:
                print(
                    f"[Coord] RELEASE recebido de {pid} mas in_cs={self.in_cs}")

    def send_grant(self, pid):
        """Envia mensagem GRANT cifrada para o PID (socket já registrado)."""
        conn = self.client_sockets.get(pid)
        if not conn:
            print(
                f"[Coord] Socket de {pid} não encontrado; não foi possível enviar GRANT")
            return
        msg = {"type": "GRANT", "pid": pid}
        self.send_message(conn, msg)

    def send_ack(self, conn):
        """Envio rápido de ACK (opcional)."""
        msg = {"type": "ACK"}
        self.send_message(conn, msg)

    def send_message(self, conn, msg: dict):
        try:
            payload = json.dumps(msg).encode('utf-8')
            payload_enc = xor_encrypt(payload, KEY)
            length = len(payload_enc).to_bytes(4, 'big')
            conn.sendall(length + payload_enc)
        except Exception as e:
            print(f"[Coord] Erro ao enviar mensagem: {e}")

# --- utilitário para receber exatamente N bytes ---


def recv_all(sock: socket.socket, n: int) -> bytes:
    data = bytearray()
    while len(data) < n:
        packet = sock.recv(n - len(data))
        if not packet:
            return None
        data.extend(packet)
    return bytes(data)


# --- main ---
if __name__ == "__main__":
    host = sys.argv[1] if len(sys.argv) >= 2 else '0.0.0.0'
    port = int(sys.argv[2]) if len(sys.argv) >= 3 else 10000
    coord = Coordinator(host, port)
    coord.start()
