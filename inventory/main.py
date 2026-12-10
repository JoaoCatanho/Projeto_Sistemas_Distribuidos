import asyncio
import os
import sqlite3
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field


REQUESTS = Counter(
    "inventory_requests_total", "Pedidos ao Inventory", ["endpoint", "http_status"]
)
LATENCY = Histogram(
    "inventory_request_duration_seconds", "Duração dos pedidos ao Inventory", ["endpoint"]
)
RESERVATIONS = Counter(
    "inventory_reservations_total",
    "Resultado dos pedidos de reserva",
    ["outcome"],  # reserved, duplicate, insufficient_stock, event_not_found, conflict
)
RELEASES = Counter(
    "inventory_releases_total",
    "Resultado dos pedidos de libertação (compensação)",
    ["outcome"],  # released, already_released, not_found
)
AVAILABLE = Gauge(
    "inventory_available_tickets", "Bilhetes disponíveis por evento", ["event_id"]
)
for outcome in ("reserved", "duplicate", "insufficient_stock", "event_not_found", "conflict"):
    RESERVATIONS.labels(outcome=outcome)
for outcome in ("released", "already_released", "not_found"):
    RELEASES.labels(outcome=outcome)


class StockRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1)
    total_tickets: int = Field(ge=0)


class ReserveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(min_length=1)
    event_id: str = Field(min_length=1)
    quantity: int = Field(ge=1)


class ReleaseRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(min_length=1)


class Stock(BaseModel):
    event_id: str
    total_tickets: int
    available_tickets: int


class Reservation(BaseModel):
    order_id: str
    event_id: str
    quantity: int
    status: str  # RESERVED ou RELEASED
    reserved_at: str
    released_at: str | None


class Refused(Exception):
    """Pedido recusado: guarda o código HTTP e o resultado para as métricas."""

    def __init__(self, status_code: int, detail: str, outcome: str):
        self.status_code = status_code
        self.detail = detail
        self.outcome = outcome


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


# --- Acesso à base de dados -------------------------------------------------
# Cada escrita corre numa transação BEGIN IMMEDIATE: o SQLite só deixa uma
# transação de escrita de cada vez, por isso a verificação do stock e a
# subtração acontecem sem nenhuma outra reserva pelo meio.

@contextmanager
def transaction(database_path: Path):
    connection = sqlite3.connect(database_path, timeout=30, isolation_level=None)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("BEGIN IMMEDIATE")
        yield connection
        connection.execute("COMMIT")
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()


@contextmanager
def reader(database_path: Path):
    connection = sqlite3.connect(database_path, timeout=30)
    connection.row_factory = sqlite3.Row
    try:
        yield connection
    finally:
        connection.close()


def initialize_database(database_path: Path):
    database_path.parent.mkdir(parents=True, exist_ok=True)
    with reader(database_path) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
    with transaction(database_path) as connection:
        connection.execute(
            """CREATE TABLE IF NOT EXISTS stock (
                event_id TEXT PRIMARY KEY,
                total_tickets INTEGER NOT NULL CHECK (total_tickets >= 0),
                available_tickets INTEGER NOT NULL
                    CHECK (available_tickets >= 0 AND available_tickets <= total_tickets)
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS reservations (
                order_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL REFERENCES stock (event_id),
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                status TEXT NOT NULL CHECK (status IN ('RESERVED', 'RELEASED')),
                reserved_at TEXT NOT NULL,
                released_at TEXT
            )"""
        )
        # O serviço arranca sem stock: cada evento é criado com POST /inventory/stock.
        rows = connection.execute("SELECT * FROM stock").fetchall()
    for row in rows:
        AVAILABLE.labels(event_id=row["event_id"]).set(row["available_tickets"])


def read_stock(connection, event_id: str) -> Stock | None:
    row = connection.execute("SELECT * FROM stock WHERE event_id = ?", (event_id,)).fetchone()
    return Stock(**dict(row)) if row else None


def set_stock(database_path: Path, request: StockRequest) -> tuple[Stock, bool]:
    """Define o total de bilhetes. Os disponíveis são o total menos o que está reservado."""
    with transaction(database_path) as connection:
        reserved = connection.execute(
            "SELECT COALESCE(SUM(quantity), 0) FROM reservations"
            " WHERE event_id = ? AND status = 'RESERVED'",
            (request.event_id,),
        ).fetchone()[0]
        if request.total_tickets < reserved:
            raise Refused(
                409,
                f"Já há {reserved} bilhetes reservados; o total não pode ser menor",
                "conflict",
            )
        created = read_stock(connection, request.event_id) is None
        connection.execute(
            """INSERT INTO stock VALUES (?, ?, ?)
               ON CONFLICT (event_id) DO UPDATE SET
                   total_tickets = excluded.total_tickets,
                   available_tickets = excluded.available_tickets""",
            (request.event_id, request.total_tickets, request.total_tickets - reserved),
        )
        return read_stock(connection, request.event_id), created


def reserve(database_path: Path, request: ReserveRequest) -> tuple[Reservation, Stock, bool]:
    with transaction(database_path) as connection:
        existing = connection.execute(
            "SELECT * FROM reservations WHERE order_id = ?", (request.order_id,)
        ).fetchone()
        if existing is not None:
            # Idempotência: repetir a mesma reserva (p.ex. num retry) não volta a descontar.
            if existing["event_id"] != request.event_id or existing["quantity"] != request.quantity:
                raise Refused(409, "Esta compra já tem uma reserva com outros dados", "conflict")
            if existing["status"] == "RELEASED":
                raise Refused(409, "A reserva desta compra já foi libertada", "conflict")
            return Reservation(**dict(existing)), read_stock(connection, request.event_id), False

        # A condição available_tickets >= quantity e a subtração são uma só
        # instrução: se não houver bilhetes suficientes, nenhuma linha muda.
        updated = connection.execute(
            """UPDATE stock SET available_tickets = available_tickets - ?
               WHERE event_id = ? AND available_tickets >= ?""",
            (request.quantity, request.event_id, request.quantity),
        ).rowcount
        if updated == 0:
            if read_stock(connection, request.event_id) is None:
                raise Refused(404, "Evento sem stock registado", "event_not_found")
            raise Refused(409, "Não há bilhetes suficientes", "insufficient_stock")

        reservation = Reservation(
            order_id=request.order_id,
            event_id=request.event_id,
            quantity=request.quantity,
            status="RESERVED",
            reserved_at=now(),
            released_at=None,
        )
        connection.execute(
            "INSERT INTO reservations VALUES (?, ?, ?, ?, ?, ?)",
            (reservation.order_id, reservation.event_id, reservation.quantity,
             reservation.status, reservation.reserved_at, reservation.released_at),
        )
        return reservation, read_stock(connection, request.event_id), True


def release(database_path: Path, request: ReleaseRequest) -> tuple[Reservation, Stock, bool]:
    with transaction(database_path) as connection:
        row = connection.execute(
            "SELECT * FROM reservations WHERE order_id = ?", (request.order_id,)
        ).fetchone()
        if row is None:
            raise Refused(404, "Não existe reserva para esta compra", "not_found")
        if row["status"] == "RELEASED":
            # Idempotência: a compensação pode ser repetida sem devolver bilhetes a mais.
            return Reservation(**dict(row)), read_stock(connection, row["event_id"]), False

        connection.execute(
            "UPDATE stock SET available_tickets = available_tickets + ? WHERE event_id = ?",
            (row["quantity"], row["event_id"]),
        )
        released_at = now()
        connection.execute(
            "UPDATE reservations SET status = 'RELEASED', released_at = ? WHERE order_id = ?",
            (released_at, request.order_id),
        )
        reservation = Reservation(**{**dict(row), "status": "RELEASED", "released_at": released_at})
        return reservation, read_stock(connection, row["event_id"]), True


def get_stock(database_path: Path, event_id: str) -> Stock | None:
    with reader(database_path) as connection:
        return read_stock(connection, event_id)


# --- API --------------------------------------------------------------------

def create_app(database_path: Path | None = None):
    database_path = database_path or Path(
        os.getenv("INVENTORY_DB_PATH", str(Path(__file__).parent / "data" / "inventory.db"))
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await asyncio.to_thread(initialize_database, database_path)
        yield

    app = FastAPI(title="TicketMEI - Inventory", lifespan=lifespan)

    @app.exception_handler(Refused)
    async def refused_handler(request: Request, exc: Refused):
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.middleware("http")
    async def measure(request: Request, call_next):
        if request.url.path == "/metrics":
            return await call_next(request)
        started_at = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            endpoint = route.path if route else "unmatched"
            LATENCY.labels(endpoint=endpoint).observe(time.perf_counter() - started_at)
            REQUESTS.labels(endpoint=endpoint, http_status=str(status_code)).inc()

    @app.post("/inventory/stock", response_model=Stock)
    async def define_stock(request: StockRequest):
        stock, created = await asyncio.to_thread(set_stock, database_path, request)
        AVAILABLE.labels(event_id=stock.event_id).set(stock.available_tickets)
        return JSONResponse(status_code=201 if created else 200, content=stock.model_dump())

    @app.post("/inventory/reserve", status_code=201)
    async def reserve_tickets(request: ReserveRequest):
        try:
            reservation, stock, created = await asyncio.to_thread(reserve, database_path, request)
        except Refused as exc:
            RESERVATIONS.labels(outcome=exc.outcome).inc()
            raise
        RESERVATIONS.labels(outcome="reserved" if created else "duplicate").inc()
        AVAILABLE.labels(event_id=stock.event_id).set(stock.available_tickets)
        body = {"reservation": reservation.model_dump(), "stock": stock.model_dump()}
        return JSONResponse(status_code=201 if created else 200, content=body)

    @app.post("/inventory/release")
    async def release_tickets(request: ReleaseRequest):
        try:
            reservation, stock, released = await asyncio.to_thread(release, database_path, request)
        except Refused as exc:
            RELEASES.labels(outcome=exc.outcome).inc()
            raise
        RELEASES.labels(outcome="released" if released else "already_released").inc()
        AVAILABLE.labels(event_id=stock.event_id).set(stock.available_tickets)
        return {"reservation": reservation.model_dump(), "stock": stock.model_dump()}

    @app.get("/inventory/{event_id}", response_model=Stock)
    async def read_inventory(event_id: str):
        stock = await asyncio.to_thread(get_stock, database_path, event_id)
        if stock is None:
            raise HTTPException(status_code=404, detail="Evento sem stock registado")
        return stock

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        return Response(generate_latest(), headers={"content-type": CONTENT_TYPE_LATEST})

    return app


app = create_app()
