# src/lamport_clock.py
import threading

class LamportClock:
    """
    Implementa um relógio lógico de Lamport para sincronização de eventos
    em um sistema distribuído.
    """
    def __init__(self, node_id):
        self.time = 0  # O valor inicial do relógio lógico
        self.node_id = node_id  # Identificador único do nó/processo
        self.lock = threading.Lock()  # Um lock para garantir acesso thread-safe ao relógio

    def increment(self):
        """
        Incrementa o relógio lógico para um evento local ou antes de enviar uma mensagem.
        Esta é a regra 1 e parte da regra 2 de Lamport.
        """
        with self.lock:
            self.time += 1
            # print(f"Node {self.node_id}: Clock incremented to {self.time}") # Para depuração
            return self.time

    def update_on_send(self):
        """
        Retorna o valor do relógio a ser incluído em uma mensagem enviada.
        Garante que o relógio seja incrementado antes do envio.
        """
        return self.increment()  # Reusa a lógica de incremento local

    def update_on_receive(self, received_time):
        """
        Atualiza o relógio lógico ao receber uma mensagem, aplicando a regra 3 de Lamport.
        O relógio é ajustado para o máximo entre o tempo local e o tempo recebido, mais um.
        """
        with self.lock:
            self.time = max(self.time, received_time) + 1
            # print(f"Node {self.node_id}: Clock updated to {self.time} after receiving from {received_time}") # Para depuração
            return self.time

    def get_time(self):
        """
        Retorna o valor atual do relógio lógico sem incrementá-lo.
        """
        with self.lock:
            return self.time