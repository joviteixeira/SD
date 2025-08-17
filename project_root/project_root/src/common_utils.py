# src/common_utils.py
import socket
import json
import time

# Mapeamento de IDs de nós para seus endereços IP e portas TCP/gRPC
# Adapte estes endereços conforme sua configuração de rede.
# Para testes locais, '127.0.0.1' é comum.
NODE_MAP = {
    "leader": {"ip": "127.0.0.1", "tcp_port": 5000, "grpc_port": 5001, "auth_port": 5002},
    "node_1": {"ip": "127.0.0.1", "tcp_port": 5010, "grpc_port": 5011},
    "node_2": {"ip": "127.0.0.1", "tcp_port": 5020, "grpc_port": 5021},
    "node_3": {"ip": "127.0.0.1", "tcp_port": 5030, "grpc_port": 5031},
}

MULTICAST_GROUP = '224.1.1.1'
MULTICAST_PORT = 5007

def send_tcp_message(target_id, message_dict):
    """
    Envia uma mensagem JSON via socket TCP para um nó específico.
    target_id: ID do nó de destino (ex: "leader", "node_1")
    message_dict: Dicionário Python a ser serializado como JSON.
    """
    target_info = NODE_MAP.get(target_id)
    if not target_info:
        print(f"Erro: ID de destino '{target_id}' não encontrado no NODE_MAP.")
        return False

    host = target_info["ip"]
    port = target_info["tcp_port"]

    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        client_socket.connect((host, port))
        message_json = json.dumps(message_dict)
        client_socket.sendall(message_json.encode('utf-8'))
        # print(f"Mensagem enviada para {target_id} ({host}:{port}): {message_json}")
        return True
    except ConnectionRefusedError:
        print(f"Erro: Conexão recusada para {target_id} ({host}:{port}). Servidor não está ativo ou porta incorreta.")
        return False
    except Exception as e:
        print(f"Erro ao enviar mensagem TCP para {target_id} ({host}:{port}): {e}")
        return False
    finally:
        client_socket.close()

def get_node_address(node_id, type="tcp"):
    """Retorna o endereço (IP, porta) de um nó dado seu ID e tipo de porta."""
    info = NODE_MAP.get(node_id)
    if info:
        if type == "tcp":
            return (info["ip"], info["tcp_port"])
        elif type == "grpc":
            return (info["ip"], info["grpc_port"])
        elif type == "auth":
            return (info["ip"], info["auth_port"])
    return None