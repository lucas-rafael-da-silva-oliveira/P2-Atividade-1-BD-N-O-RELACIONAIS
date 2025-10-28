import os, json, asyncio
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import aio_pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
QUEUE_NAME = os.getenv("QUEUE_NAME", "mensagens")
ENABLE_CONSUMER = os.getenv("ENABLE_CONSUMER", "true").lower() in ("1", "true", "yes", "on")

app = FastAPI(title="Trabalho - Lucas Rafael da Silva Oliveira")

class Mensagem(BaseModel):
    nome: str = Field(..., min_length=1, max_length=100)
    texto: str = Field(..., min_length=1, max_length=5000)

pub_connection: aio_pika.RobustConnection | None = None
cons_connection: aio_pika.RobustConnection | None = None
cons_channel: aio_pika.abc.AbstractChannel | None = None

async def get_pub_connection() -> aio_pika.RobustConnection:
    global pub_connection
    if pub_connection is None or pub_connection.is_closed:
        pub_connection = await aio_pika.connect_robust(RABBITMQ_URL)
    return pub_connection


@app.on_event("startup")
async def startup():
    pub_conn = await get_pub_connection()
    ch = await pub_conn.channel()
    await ch.declare_queue(QUEUE_NAME, durable=True)
    await ch.close()

    if ENABLE_CONSUMER:
        global cons_connection, cons_channel
        cons_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        cons_channel = await cons_connection.channel()
        await cons_channel.set_qos(10)
        queue = await cons_channel.declare_queue(QUEUE_NAME, durable=True)
        app.consumer_task = asyncio.create_task(consumer_loop(queue))
        print(f"[consumer] HABILITADO — lendo da fila '{QUEUE_NAME}'")
    else:
        print("[consumer] DESABILITADO — variável ENABLE_CONSUMER=False")


@app.on_event("shutdown")
async def shutdown():
    """Fecha as conexões e cancela o consumer"""
    task = getattr(app, "consumer_task", None)
    if task and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    global cons_channel, cons_connection, pub_connection
    try:
        if cons_channel and not cons_channel.is_closed:
            await cons_channel.close()
    except Exception:
        pass
    try:
        if cons_connection and not cons_connection.is_closed:
            await cons_connection.close()
    except Exception:
        pass
    try:
        if pub_connection and not pub_connection.is_closed:
            await pub_connection.close()
    except Exception:
        pass

async def consumer_loop(queue: aio_pika.abc.AbstractQueue):
    print(f"[consumer] Lendo mensagens da fila '{QUEUE_NAME}'...")
    async with queue.iterator() as q:
        async for message in q:
            async with message.process():
                try:
                    data = json.loads(message.body.decode("utf-8"))
                except Exception:
                    data = {"raw": message.body.decode("utf-8", "ignore")}
                print(f"[consumer] Recebido: {data}")

@app.get("/")
async def health():
    return {"ok": True, "queue": QUEUE_NAME, "consumer_enabled": ENABLE_CONSUMER}


@app.post("/enviar")
async def enviar(msg: Mensagem):
    try:
        conn = await get_pub_connection()
        channel = await conn.channel()
        try:
            await channel.declare_queue(QUEUE_NAME, durable=True)
            body = json.dumps(msg.dict(), ensure_ascii=False).encode("utf-8")
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=body,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT
                ),
                routing_key=QUEUE_NAME,
            )
        finally:
            if not channel.is_closed:
                await channel.close()
        return {"status": "enviado", "payload": msg.dict()}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Falha ao publicar: {e}")
