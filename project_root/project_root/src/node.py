# src/node.py
import grpc
from concurrent import futures
import time
import psutil
import socket
import threading
import json
import sys
import uuid  # Para gerar snapshot_id

# Importar módulos gerados pelo gRPC
import monitor_pb2
import monitor_pb2_grpc

# Importar classes e utilitários
from lamport_clock import LamportClock
from common_utils import NODE_MAP, send_tcp_message, get_node_address


class MonitorServicer(monitor_pb2_grpc.MonitorServiceServicer):
    """Implementa o serviço gRPC para monitoramento de recursos."""

    def __init__(self, node_id, lamport_clock_instance):
        self.node_id = node_id
        self.lamport_clock = lamport_clock_instance

    def GetStatus(self, request, context):
        """Método RPC para obter o status de recursos do nó."""
        # sincroniza Lamport ao receber RPC
        self.lamport_clock.update_on_receive(request.lamport_timestamp)

        cpu_usage = psutil.cpu_percent(interval=0.5)
        memory_info = psutil.virtual_memory()
        memory_usage = memory_info.percent
        uptime_seconds = time.time() - psutil.boot_time()
        uptime_str = str(time.strftime("%H:%M:%S", time.gmtime(uptime_seconds)))

        print(
            f"[{self.node_id}][Lamport: {self.lamport_clock.get_time()}] "
            f"Received GetStatus request from {request.node_id}. CPU: {cpu_usage}%, Mem: {memory_usage}%"
        )

        return monitor_pb2.ResourceResponse(
            cpu_usage=cpu_usage,
            memory_usage=memory_usage,
            uptime=uptime_str,
            lamport_timestamp=self.lamport_clock.get_time()
        )


class Node:
    def __init__(self, node_id):
        self.node_id = node_id
        self.lamport_clock = LamportClock(node_id)

        # ids e endereços
        self.leader_id = "leader"
        self.all_node_ids = sorted(NODE_MAP.keys())
        self.tcp_host, self.tcp_port = get_node_address(node_id, "tcp")
        self.grpc_host, self.grpc_port = get_node_address(node_id, "grpc")

        # heartbeats dos nós -> líder
        self.heartbeat_interval = 5
        self.election_timeout = 10

        # líder conhecido inicialmente (aponta para "leader")
        self.current_leader = self.leader_id

        # controle de eleição
        self.election_in_progress = False
        self.ok_responses_received = threading.Event()
        self.coordinator_received = threading.Event()
        self.is_active = True

        # --- Leader failure detection (watchdog) ---
        self.last_leader_seen = time.time()        # atualizado ao receber LEADER_HEARTBEAT/COORDINATOR
        self.leader_hb_interval = 4                # mesmo valor do líder
        self.leader_failure_timeout = 3 * self.leader_hb_interval + 1  # ~13s

        # Chandy-Lamport
        # {snapshot_id: {'local_state':..., 'channel_states': {sender_id: [msgs]}, 'lamport_timestamp': int}}
        self.snapshot_states = {}
        # {snapshot_id: {sender_id: [msgs_in_transit]}}
        self.recording_channels = {}
        self.first_marker_received_for_snapshot = set()

        # Canais de entrada (todos os outros nós + líder)
        self.incoming_channels = {nid: True for nid in self.all_node_ids if nid != self.node_id}

    # ------------------- servidores -------------------

    def start_grpc_server(self):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        monitor_pb2_grpc.add_MonitorServiceServicer_to_server(
            MonitorServicer(self.node_id, self.lamport_clock), server
        )
        server.add_insecure_port(f'[::]:{self.grpc_port}')
        server.start()
        print(f"[{self.node_id}] gRPC Server started on port {self.grpc_port}")
        server.wait_for_termination()

    def start_tcp_server(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((self.tcp_host, self.tcp_port))
        server_socket.listen(5)
        print(f"[{self.node_id}] TCP Server listening on {self.tcp_host}:{self.tcp_port}")
        while self.is_active:
            try:
                conn, addr = server_socket.accept()
                threading.Thread(target=self.handle_client_connection, args=(conn, addr), daemon=True).start()
            except Exception as e:
                print(f"[{self.node_id}] Erro no servidor TCP: {e}")
                break

    def handle_client_connection(self, conn, addr):
        try:
            while True:
                data = conn.recv(4096).decode('utf-8')
                if not data:
                    break
                try:
                    message = json.loads(data)
                    self.handle_incoming_tcp_message(message, addr)
                except json.JSONDecodeError:
                    print(f"[{self.node_id}] Erro ao decodificar JSON de {addr}: {data}")
        except Exception as e:
            print(f"[{self.node_id}] Erro na comunicação TCP com {addr}: {e}")
        finally:
            conn.close()

    # ------------------- watchdog do líder -------------------

    def _leader_watchdog_loop(self):
        """Dispara Bully se o líder sumir por muito tempo."""
        while self.is_active:
            elapsed = time.time() - self.last_leader_seen
            if (
                    elapsed > self.leader_failure_timeout
                    and not self.election_in_progress
                    and self.current_leader != self.node_id
            ):
                print(f"[{self.node_id}] Leader heartbeat timed out ({elapsed:.1f}s). Initiating election (Bully).")
                self.initiate_election()
                time.sleep(1.0)  # evita spam durante timeout
            time.sleep(0.5)

    # ------------------- TCP inbound -------------------

    def handle_incoming_tcp_message(self, message, sender_addr):
        sender_id = message.get("sender_id", "unknown")
        # sincroniza Lamport ao receber qualquer mensagem
        self.lamport_clock.update_on_receive(message["lamport_timestamp"])

        print(f"[{self.node_id}][Lamport: {self.lamport_clock.get_time()}] Received {message['type']} from {sender_id}")

        # grava mensagens em trânsito para snapshots ativos
        for sid, channels_to_record in list(self.recording_channels.items()):
            if sender_id in channels_to_record:
                channels_to_record[sender_id].append(message)
                print(f"[{self.node_id}] Recorded message from {sender_id} for snapshot {sid} (in transit).")

        # roteia por tipo
        if message["type"] == "HEARTBEAT":
            pass  # coração batendo do nó -> líder (nós não processam aqui)
        elif message["type"] == "ELECTION":
            self.receive_election_message(message)
        elif message["type"] == "OK":
            self.receive_ok_message(message)
        elif message["type"] == "COORDINATOR":
            self.receive_coordinator_message(message)
        elif message["type"] == "MARKER":
            self.handle_marker_message(message, sender_id)
        elif message["type"] == "PARTIAL_SNAPSHOT":
            pass  # só o líder recebe/agrega
        elif message["type"] == "LEADER_HEARTBEAT":
            # líder está vivo
            self.last_leader_seen = time.time()
            if self.current_leader != message.get("sender_id"):
                self.current_leader = message.get("sender_id")
        else:
            print(f"[{self.node_id}] Tipo de mensagem desconhecido: {message['type']}")

    # ------------------- heartbeats nó -> líder -------------------

    def send_heartbeat(self):
        self.lamport_clock.increment()
        heartbeat_msg = {
            "type": "HEARTBEAT",
            "sender_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.get_time()
        }
        if self.current_leader:
            send_tcp_message(self.current_leader, heartbeat_msg)
        else:
            print(f"[{self.node_id}] Não há líder conhecido para enviar heartbeat.")

    def start_heartbeat_sender(self):
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

    def _heartbeat_loop(self):
        while self.is_active:
            self.send_heartbeat()
            time.sleep(self.heartbeat_interval)

    # ------------------- Bully Algorithm -------------------

    def initiate_election(self):
        if self.election_in_progress:
            return

        self.election_in_progress = True
        self.ok_responses_received.clear()
        self.coordinator_received.clear()

        self.lamport_clock.increment()
        print(f"[{self.node_id}][Lamport: {self.lamport_clock.get_time()}] Initiates election.")

        higher_nodes = [nid for nid in self.all_node_ids if nid > self.node_id]

        if not higher_nodes:
            self.become_coordinator()
            return

        election_msg = {
            "type": "ELECTION",
            "sender_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.get_time()
        }
        for node_id_target in higher_nodes:
            send_tcp_message(node_id_target, election_msg)

        threading.Thread(target=self._wait_for_ok_responses, daemon=True).start()

    def _wait_for_ok_responses(self):
        if not self.ok_responses_received.wait(timeout=self.election_timeout):
            print(f"[{self.node_id}] Did not receive OK from higher nodes. Becoming coordinator.")
            self.become_coordinator()
        else:
            print(f"[{self.node_id}] Received OK from higher node. Awaiting COORDINATOR message.")
            self.election_in_progress = False

    def receive_election_message(self, message):
        sender_id = message["sender_id"]

        ok_msg = {
            "type": "OK",
            "sender_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.update_on_send()
        }
        send_tcp_message(sender_id, ok_msg)

        if self.node_id > sender_id and not self.election_in_progress:
            self.initiate_election()

        # ao participar da eleição, considera que "viu" o líder
        self.last_leader_seen = time.time()

    def become_coordinator(self):
        self.current_leader = self.node_id
        self.election_in_progress = False
        self.lamport_clock.increment()
        print(f"[{self.node_id}][Lamport: {self.lamport_clock.get_time()}] IS THE NEW COORDINATOR!")

        coordinator_msg = {
            "type": "COORDINATOR",
            "leader_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.get_time()
        }
        for node_id_target in self.all_node_ids:
            if node_id_target != self.node_id:
                send_tcp_message(node_id_target, coordinator_msg)
        self.coordinator_received.set()

    def receive_ok_message(self, message):
        sender_id = message["sender_id"]
        print(f"[{self.node_id}] Received OK from {sender_id}.")
        self.ok_responses_received.set()

    def receive_coordinator_message(self, message):
        leader_id = message["leader_id"]
        self.current_leader = leader_id
        self.election_in_progress = False
        print(f"[{self.node_id}] Acknowledges new leader: {leader_id}.")
        self.coordinator_received.set()
        if self.node_id == self.current_leader:
            print(f"[{self.node_id}] I am the leader. Starting leader specific tasks...")
        # reseta o watchdog
        self.last_leader_seen = time.time()

    # ------------------- Chandy-Lamport -------------------

    def get_current_local_state(self):
        cpu_usage = psutil.cpu_percent(interval=0.5)
        memory_info = psutil.virtual_memory()
        memory_usage = memory_info.percent
        uptime_seconds = time.time() - psutil.boot_time()
        uptime_str = str(time.strftime("%H:%M:%S", time.gmtime(uptime_seconds)))

        return {
            "cpu_usage": cpu_usage,
            "memory_usage": memory_usage,
            "uptime": uptime_str
        }

    def send_partial_snapshot_to_leader(self, snapshot_id, partial_snapshot_data):
        message = {
            "type": "PARTIAL_SNAPSHOT",
            "snapshot_id": snapshot_id,
            "sender_id": self.node_id,
            "lamport_timestamp": self.lamport_clock.update_on_send(),
            "data": partial_snapshot_data
        }
        send_tcp_message(self.leader_id, message)
        print(f"[{self.node_id}] Sent partial snapshot for {snapshot_id} to leader.")

    def handle_marker_message(self, message, sender_id):
        snapshot_id = message["snapshot_id"]

        if snapshot_id not in self.first_marker_received_for_snapshot:
            self.first_marker_received_for_snapshot.add(snapshot_id)

            self.snapshot_states[snapshot_id] = {
                'local_state': self.get_current_local_state(),
                'channel_states': {ch: [] for ch in self.incoming_channels.keys()},
                'lamport_timestamp': self.lamport_clock.get_time()
            }

            print(f"[{self.node_id}] Recorded local state for snapshot {snapshot_id} at Lamport time {self.lamport_clock.get_time()}")

            marker_to_send = {
                "type": "MARKER",
                "snapshot_id": snapshot_id,
                "sender_id": self.node_id,
                "lamport_timestamp": self.lamport_clock.update_on_send()
            }
            for node_id_target in self.all_node_ids:
                if node_id_target != self.node_id:
                    send_tcp_message(node_id_target, marker_to_send)

            self.recording_channels[snapshot_id] = {
                ch: [] for ch in self.incoming_channels.keys() if ch != sender_id
            }

            print(f"[{self.node_id}] Started recording messages for snapshot {snapshot_id} on channels: {list(self.recording_channels[snapshot_id].keys())}")

        else:
            if snapshot_id in self.recording_channels and sender_id in self.recording_channels[snapshot_id]:
                self.snapshot_states[snapshot_id]['channel_states'][sender_id] = \
                    self.recording_channels[snapshot_id].pop(sender_id)

                print(f"[{self.node_id}] Stopped recording for channel {sender_id} for snapshot {snapshot_id}. "
                      f"Messages in transit: {len(self.snapshot_states[snapshot_id]['channel_states'][sender_id])}")

                if not self.recording_channels[snapshot_id]:
                    print(f"[{self.node_id}] Completed its part of snapshot {snapshot_id}. Sending to leader.")
                    self.send_partial_snapshot_to_leader(snapshot_id, self.snapshot_states[snapshot_id])
                    del self.snapshot_states[snapshot_id]
                    self.first_marker_received_for_snapshot.remove(snapshot_id)

    # ------------------- run -------------------

    def run(self):
        threading.Thread(target=self.start_grpc_server, daemon=True).start()
        threading.Thread(target=self.start_tcp_server, daemon=True).start()
        threading.Thread(target=self.start_heartbeat_sender, daemon=True).start()
        threading.Thread(target=self._leader_watchdog_loop, daemon=True).start()

        try:
            while self.is_active:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"[{self.node_id}] Shutting down...")
            self.is_active = False
            sys.exit(0)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Uso: python node.py <node_id>")
        sys.exit(1)

    node_id = sys.argv[1]
    if node_id not in NODE_MAP:
        print(f"Erro: node_id '{node_id}' não encontrado no NODE_MAP.")
        sys.exit(1)

    node = Node(node_id)
    node.run()
