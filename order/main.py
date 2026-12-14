import threading
from fastapi.responses import JSONResponse
from prometheus_client import Gauge, Histogram
import sqlite3
import random
import time
import uuid
from datetime import datetime, timezone
from enum import Enum
from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import json
import os
import pika
app = FastAPI(title="TicketMEI - Order")

CATALOG_URL = "http://catalog:8001/events"  # URL do serviço Catalog
PAYMENT_URL = "http://payment:8003/payments" # URL do payment
INVENTORY_URL = os.getenv("INVENTORY_URL", "http://inventory:8005/inventory")
CB_STATE = Gauge("circuit_breaker_state", "0=Closed, 1=Open, 2=Half-Open")


MAX_TICKETS = 4  # limite de bilhetes por pedido (RF2)
MAX_TENTATIVAS = 3  # quantas vezes tentamos o Payment antes de desistir, é 3 porque é um numero medio

ORDERS_INITIATED = Counter(
    "orders_initiated_total",
    "Total de pedidos criados",
    ["status"],
)  # contador de pedidos criados, com label status

PAYMENT_REQUEST_NUMBER = Counter("payment_client_requests_total", "Pedidos do Order ao Payment (cada tentativa conta)",
    ["status"],)

# ---------- Métricas da Saga ----------
SAGA_INITIATED = Counter("saga_transactions_initiated_total", "Sagas de checkout iniciadas")
SAGA_SUCCESS = Counter("saga_transactions_success_total", "Sagas concluídas com sucesso")
SAGA_ABORTED = Counter("saga_transactions_aborted_total", "Sagas abortadas (falharam)")
SAGA_COMPENSATIONS = Counter(
    "saga_compensations_executed_total",
    "Compensações (release do bilhete) executadas",
    ["outcome"],  # success ou failed
)
SAGA_DURATION = Histogram(
    "saga_duration_seconds",
    "Duração da Saga, para comparar sucesso vs compensada",
    ["result"],  # success, compensated, aborted
)

CB_FALLBACKS = Counter("circuit_breaker_fallbacks_total",
    "Compras recusadas logo porque o circuito estava aberto")

class OrderStatus(str, Enum):
    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"


# O que o cliente envia no POST /orders
class OrderRequest(BaseModel):
    costumer_id: str
    event_id: str
    tickets_quantity: int = Field(ge=1, le=MAX_TICKETS)  # o Pydantic valida sozinho (422)
    email: str


# A compra tal como fica guardada (campos do enunciado)
class Order(BaseModel):
    id: str
    costumer_id: str
    event_id: str
    tickets_quantity: int
    email: str
    total_amount: float
    created_at: str
    status: OrderStatus

class CircuitoAberto(Exception):
    """O circuito está aberto: nem tentamos chamar o Payment."""

class CircuitBreaker:
    CLOSED, OPEN, HALF_OPEN = 0, 1, 2

    def __init__(self, limite_falhas=5, tempo_aberto=15.0):
        self.limite_falhas = limite_falhas  # falhas seguidas até abrir
        self.tempo_aberto = tempo_aberto    # segundos em OPEN antes de testar
        self.falhas = 0
        self.aberto_em = 0.0
        self.lock = threading.Lock()
        self._mudar(self.CLOSED)

    def _mudar(self, novo):
        self.estado = novo
        CB_STATE.set(novo)  # o Prometheus vê sempre o estado atual

    def pode_chamar(self) -> bool:
        with self.lock:
            if self.estado == self.CLOSED:
                return True
            if self.estado == self.OPEN and time.monotonic() - self.aberto_em >= self.tempo_aberto:
                self._mudar(self.HALF_OPEN)  # deixa passar UM pedido de teste
                return True
            return False  # OPEN, ou HALF_OPEN com o teste já a decorrer

    def sucesso(self):
        with self.lock:
            self.falhas = 0
            self._mudar(self.CLOSED)

    def falha(self):
        with self.lock:
            self.falhas += 1
            if self.estado == self.HALF_OPEN or self.falhas >= self.limite_falhas:
                self.aberto_em = time.monotonic()
                self._mudar(self.OPEN)

cb = CircuitBreaker()

# ORDERS: dict[str, Order] = {}   compras guardadas em memória: {order_id: Order}

DB_PATH = os.getenv("DB_PATH", "data/orders.db")

def ligar():
    con = sqlite3.connect(DB_PATH, timeout= 15)
    con.row_factory = sqlite3.Row
    return con

os.makedirs(os.path.dirname(DB_PATH), exist_ok= True)
with ligar() as con:
    con.execute("""
        Create table if not exists orders (
            id text primary key,
            costumer_id text not null,
            event_id text not null, 
            tickets_quantity integer not null,
            email text not null,
            total_amount real not null,
            created_at text not null,
            status text not null
        )
""")

def guardar(order: Order):
    with ligar() as con:
        con.execute("""

            Insert or Replace into orders Values(?,?,?,?,?,?,?, ?)

        """, (order.id, order.costumer_id, order.event_id, order.tickets_quantity, order.email, order.total_amount, order.created_at, order.status.value)
        )

def ler_order(order_id : str) -> Order | None:
    with ligar() as con:
        linha = con.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
    return Order(**dict(linha)) if linha else None

def chama_payment(order: Order) -> bool:
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        if not cb.pode_chamar():
            raise CircuitoAberto()   # nem chega a chamar o Payment
        if tenta_payment(order):
            cb.sucesso()
            return True
        cb.falha()
        if tentativa < MAX_TENTATIVAS:
            time.sleep(random.uniform(0, 0.1 * 2 ** tentativa))
    return False

def tenta_payment(order: Order) -> bool:
    try:
        r = httpx.post(
            PAYMENT_URL,
            json={"order_id": order.id, "amount": order.total_amount},
            timeout=2.0,
            )
    except httpx.TimeoutException:
        PAYMENT_REQUEST_NUMBER.labels(status="timeout").inc()
        return False
    except httpx.RequestError:
        PAYMENT_REQUEST_NUMBER.labels(status="error").inc()
        return False
    if r.status_code == 201:
        PAYMENT_REQUEST_NUMBER.labels(status="2xx").inc()
        return True
    PAYMENT_REQUEST_NUMBER.labels(status=str(r.status_code)).inc()
    return False

@app.post("/orders", status_code=201)

def create_order(req: OrderRequest):
    # 1. Perguntar o preço ao Catalog (comunicação síncrona)
    try:
        r = httpx.get(f"{CATALOG_URL}/{req.event_id}", timeout=3.0)
    except httpx.RequestError:
        raise HTTPException(status_code=503, detail="Catalog indisponível")
    if r.status_code == 404:
        raise HTTPException(status_code=404, detail="Evento não encontrado")
    if r.status_code != 200:
        raise HTTPException(status_code=502, detail="Erro no Catalog")
    price = r.json()["price_eur"]

    # 2. Criar a compra no estado PENDING
    order_id = str(uuid.uuid4())
    order = Order(
        id=order_id,
        costumer_id=req.costumer_id,
        event_id=req.event_id,
        tickets_quantity=req.tickets_quantity,
        email=req.email,
        total_amount=price * req.tickets_quantity,
        created_at=datetime.now(timezone.utc).isoformat(),
        status=OrderStatus.PENDING,
    )
    # ORDERS[order_id] = order
    guardar(order)

       # ===================== SAGA ORQUESTRADA =====================
    # O Order é o orquestrador: manda cada serviço fazer um passo e,
    # se um passo falhar, manda desfazer os anteriores (compensação).
    SAGA_INITIATED.inc()
    inicio = time.monotonic()

    # Passo 1 da Saga: reservar os bilhetes no Inventory
    reserva = reservar_bilhetes(order)
    if reserva != "OK":
        if reserva == "INCERTO":
            compensar(order)  # o release é idempotente, por isso é seguro tentar
        if reserva == "SEM_STOCK":
            return abortar(order, inicio, "aborted", 409, "Sem bilhetes disponíveis")
        if reserva == "SEM_EVENTO":
            return abortar(order, inicio, "aborted", 404, "Evento sem stock no Inventory")
        return abortar(order, inicio, "aborted", 503, "Inventory indisponível")

    # Passo 2 da Saga: cobrar no Payment (com retry + circuit breaker)
    try:
        pago = chama_payment(order)
    except CircuitoAberto:
        CB_FALLBACKS.inc()
        compensar(order)  # COMPENSAÇÃO: devolver os bilhetes
        return abortar(order, inicio, "compensated", 503,
                       "Payment system unavailable, try again later")
    if not pago:
        compensar(order)  # COMPENSAÇÃO: devolver os bilhetes
        return abortar(order, inicio, "compensated", 502, "Pagamento falhou")

    # Passo 3 da Saga: confirmar a compra na OrderDB
    order.status = OrderStatus.CONFIRMED
    guardar(order)
    SAGA_SUCCESS.inc()
    SAGA_DURATION.labels(result="success").observe(time.monotonic() - inicio)
    ORDERS_INITIATED.labels(status="CONFIRMED").inc()

    # Depois da Saga: avisar o Notification (assíncrono).
    # A compra já está paga; se o RabbitMQ falhar não a desfazemos.
    try:
        publish_order_created(order)
    except (pika.exceptions.AMQPError, OSError) as exc:
        print(f"[order] OrderCreated não publicado para {order.id}: {exc}")
    return order


def publish_order_created(order: Order):
    parameters = pika.URLParameters(
        os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/ticketmei")
    )
    parameters.socket_timeout = 3
    parameters.blocked_connection_timeout = 3

    with pika.BlockingConnection(parameters) as connection:
        channel = connection.channel()

        channel.exchange_declare(exchange="orders.exchange", exchange_type="direct", durable=True)
        channel.queue_declare(queue="orders.created", durable=True)
        channel.queue_bind(queue="orders.created", exchange="orders.exchange", routing_key="order.created")
        channel.confirm_delivery()

        message = {
            "type": "OrderCreated",
            "order": order.model_dump(mode="json"),
        }

        channel.basic_publish(
            exchange="orders.exchange", 
            routing_key="order.created",     
            body=json.dumps(message).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                message_id=order.id,
            ),
            mandatory=True,
        )

def reservar_bilhetes(order: Order) -> str:
    """Devolve "OK", "SEM_STOCK", "SEM_EVENTO" ou "INCERTO" (erro/timeout)."""
    try:
        r = httpx.post(
            f"{INVENTORY_URL}/reserve",
            json={"order_id": order.id, "event_id": order.event_id,
                  "quantity": order.tickets_quantity},
            timeout=3.0,
        )
    except httpx.RequestError:
        return "INCERTO"
    # 201 = reserva nova; 200 = a mesma reserva repetida (idempotente)
    if r.status_code in (200, 201):
        return "OK"
    if r.status_code == 409:
        return "SEM_STOCK"
    if r.status_code == 404:
        return "SEM_EVENTO"  # o evento não tem stock definido no Inventory
    return "INCERTO"


def compensar(order: Order) -> bool:
    """Transação de compensação: POST /inventory/release (até 3 tentativas)."""
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        try:
            r = httpx.post(
                f"{INVENTORY_URL}/release",
                json={"order_id": order.id},  # o Inventory só aceita order_id
                timeout=3.0,
            )
            # 200 = bilhetes devolvidos (ou já devolvidos antes);
            # 404 = a reserva nunca chegou a existir, não há nada a devolver.
            if r.status_code in (200, 404):
                SAGA_COMPENSATIONS.labels(outcome="success").inc()
                return True
        except httpx.RequestError:
            pass
        time.sleep(random.uniform(0, 0.1 * 2 ** tentativa))
    SAGA_COMPENSATIONS.labels(outcome="failed").inc()
    return False


def abortar(order: Order, inicio: float, resultado: str, http_status: int, erro: str):
    """Marca a compra FAILED, conta a Saga como abortada e responde ao cliente."""
    order.status = OrderStatus.FAILED
    guardar(order)
    SAGA_ABORTED.inc()
    SAGA_DURATION.labels(result=resultado).observe(time.monotonic() - inicio)
    ORDERS_INITIATED.labels(status="FAILED").inc()
    return JSONResponse(status_code=http_status, content={"error": erro})

@app.get("/orders/{order_id}")

def get_order(order_id : str):
    order = ler_order(order_id)
    if order is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado")
    return order

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)