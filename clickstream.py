"""Schemas and seeded synthetic session generation."""
import os
from typing import Literal
from uuid import UUID

from dotenv import load_dotenv
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

load_dotenv()

TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DATABASE = os.getenv("DATABASE_URL") or os.getenv("SUPABASE_DB_URL")
PREDICT_URL = os.getenv("ML_API_URL", "http://127.0.0.1:8000/predict")

DEVICES = ("Desktop", "Mobile", "Tablet")
PRODUCTS = {"Laptop": (800, 1500), "Headphones": (50, 250), "Keyboard": (30, 120)}


class Prefix(BaseModel):
    model_config = ConfigDict(extra="forbid")

    views: int = Field(ge=1, le=30)
    in_cart: bool
    device: Literal["Desktop", "Mobile", "Tablet"]
    price: float = Field(ge=0, le=9_999_999_999.99, allow_inf_nan=False)


class Event(BaseModel):
    event_id: UUID
    batch: str = Field(min_length=1, max_length=100)
    session_id: UUID
    emitted_at: AwareDatetime
    action: Literal["view", "add_to_cart", "purchase"]
    product: str
    prefix: Prefix


def synthetic_session(rng):
    product = rng.choice(list(PRODUCTS))
    price = round(rng.uniform(*PRODUCTS[product]), 2)
    views = rng.randint(1, 8)
    device = rng.choice(DEVICES)
    in_cart = rng.random() < 0.35
    prefix = Prefix(views=views, in_cart=in_cart, device=device, price=price)
    probability = 0.035 + 0.045 * views + 0.32 * in_cart + 0.09 * (device == "Desktop")
    probability -= 0.16 * (price > 800)
    return product, prefix, rng.random() < max(0.02, probability)
