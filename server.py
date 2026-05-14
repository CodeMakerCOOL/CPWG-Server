import os
import select
import socket
import threading
import uuid


class TCPServer:
    """A simple threaded TCP server with client management and message queuing."""

    def __init__(self, host="0.0.0.0", port=5000, recv_buffer_size=4096, encoding="utf-8"):
        self.host = host
        self.port = port
        self.recv_buffer_size = recv_buffer_size
        self.encoding = encoding

        self.server_socket = None
        self._clients = {}  # client_id -> (socket, address)
        self._socket_to_id = {}  # socket -> client_id
        self._buffers = {}  # client_id -> pending bytes
        self._message_queues = {}  # client_id -> [messages]

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread = None

    def start(self):
        """Start the TCP server in a background thread."""
        with self._lock:
            if self.is_running:
                raise RuntimeError("Server is already running")

            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind((self.host, self.port))
            self.server_socket.listen()
            self.server_socket.setblocking(False)

            self._stop_event.clear()
            self._thread = threading.Thread(target=self._server_loop, daemon=True)
            self._thread.start()

        print(f"Server started on {self.host}:{self.port}")

    def stop(self):
        """Stop the server and disconnect all clients."""
        with self._lock:
            self._stop_event.set()

        if self._thread:
            self._thread.join(timeout=2.0)
            self._thread = None

        self._close_all_clients()
        if self.server_socket:
            try:
                self.server_socket.close()
            except OSError:
                pass
            self.server_socket = None

        print("Server stopped")

    @property
    def is_running(self):
        return self._thread is not None and self._thread.is_alive()

    def getConnected(self):
        """Return a list of connected client IDs."""
        with self._lock:
            return list(self._clients.keys())

    def receiveAll(self):
        """Return queued messages from all clients and clear the queue."""
        with self._lock:
            messages = {client_id: msgs[:] for client_id, msgs in self._message_queues.items()}
            for client_id in self._message_queues:
                self._message_queues[client_id].clear()
            return messages

    def sendTo(self, client_id, message):
        """Send a string message to a specific client."""
        payload = self._encode_message(message)
        with self._lock:
            client = self._clients.get(client_id)
            if not client:
                raise KeyError(f"Client '{client_id}' is not connected")
            sock, _ = client
        return self._send_socket(sock, payload, client_id)

    def broadcast(self, message):
        """Send a string message to every connected client."""
        payload = self._encode_message(message)
        failed = []
        with self._lock:
            client_items = list(self._clients.items())
        for client_id, (sock, _) in client_items:
            if not self._send_socket(sock, payload, client_id):
                failed.append(client_id)
        return failed

    def _encode_message(self, message):
        if not isinstance(message, (bytes, bytearray)):
            message = str(message)
        if isinstance(message, str):
            message = message.encode(self.encoding)
        return message + b"\n"

    def _send_socket(self, sock, payload, client_id=None):
        try:
            sock.sendall(payload)
            return True
        except (BrokenPipeError, ConnectionResetError, OSError):
            if client_id is not None:
                self._disconnect_client(client_id)
            return False

    def _accept_new_client(self):
        try:
            new_socket, address = self.server_socket.accept()
            new_socket.setblocking(False)
            client_id = str(uuid.uuid4())
            with self._lock:
                self._clients[client_id] = (new_socket, address)
                self._socket_to_id[new_socket] = client_id
                self._buffers[client_id] = b""
                self._message_queues[client_id] = []
            print(f"Client connected: {client_id} from {address}")
            self.sendTo(client_id, f"WELCOME {client_id}")
        except BlockingIOError:
            return
        except OSError as error:
            print(f"Accept failed: {error}")

    def _read_from_client(self, sock):
        client_id = self._socket_to_id.get(sock)
        if not client_id:
            return

        try:
            data = sock.recv(self.recv_buffer_size)
        except (ConnectionResetError, OSError):
            self._disconnect_client(client_id)
            return

        if not data:
            self._disconnect_client(client_id)
            return

        with self._lock:
            buffer = self._buffers[client_id] + data
            lines = buffer.split(b"\n")
            self._buffers[client_id] = lines.pop() if lines else b""
            for raw_line in lines:
                message = raw_line.decode(self.encoding, errors="replace").strip("\r\n")
                if message:
                    self._message_queues[client_id].append(message)
                    print(f"Received from {client_id}: {message}")

    def _disconnect_client(self, client_id):
        with self._lock:
            client = self._clients.pop(client_id, None)
            self._buffers.pop(client_id, None)
            self._message_queues.pop(client_id, None)
        if client:
            sock, address = client
            self._socket_to_id.pop(sock, None)
            try:
                sock.close()
            except OSError:
                pass
            print(f"Client disconnected: {client_id} from {address}")

    def _close_all_clients(self):
        with self._lock:
            client_ids = list(self._clients.keys())
        for client_id in client_ids:
            self._disconnect_client(client_id)

    def _server_loop(self):
        while not self._stop_event.is_set():
            with self._lock:
                sockets = [self.server_socket] + [sock for sock, _ in self._clients.values()]
            if not sockets:
                continue
            try:
                readable, _, exceptional = select.select(sockets, [], sockets, 0.5)
            except OSError:
                break

            for sock in readable:
                if sock is self.server_socket:
                    self._accept_new_client()
                else:
                    self._read_from_client(sock)

            for sock in exceptional:
                client_id = self._socket_to_id.get(sock)
                if client_id:
                    self._disconnect_client(client_id)

    def run_forever(self):
        """Run the server in the foreground until interrupted."""
        try:
            self.start()
            while self.is_running:
                self._stop_event.wait(1.0)
        except KeyboardInterrupt:
            print("Keyboard interrupt received, stopping server...")
        finally:
            self.stop()


def main():
    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "5000"))
    server = TCPServer(host=host, port=port)
    server.start()
    print("Type Ctrl+C to stop the server.")

    try:
        while True:
            messages = server.receiveAll()
            if messages:
                for client_id, client_messages in messages.items():
                    for message in client_messages:
                        print(f"[{client_id}] {message}")
                        if message.upper() == "PING":
                            server.sendTo(client_id, "PONG")
                        elif message.upper() == "WHO":
                            connected = ", ".join(server.getConnected())
                            server.sendTo(client_id, f"CONNECTED {connected}")
                        else:
                            server.broadcast(f"{client_id}: {message}")
            threading.Event().wait(0.1)
    except KeyboardInterrupt:
        print("Stopping server...")
    finally:
        server.stop()


if __name__ == "__main__":
    main()
