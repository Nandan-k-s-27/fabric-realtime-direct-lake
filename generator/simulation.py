"""One simulated quick-commerce business.

Live events and batch files are two projections of the same orders, which is what makes it possible
to check that both paths through Fabric end at the same totals.
"""

import random
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

IST = timezone(timedelta(hours=5, minutes=30))  # the business day; everything else is UTC

CITIES = {
    "Bengaluru": 0.24,
    "Mumbai": 0.20,
    "Delhi": 0.17,
    "Hyderabad": 0.12,
    "Chennai": 0.09,
    "Pune": 0.08,
    "Kolkata": 0.06,
    "Kochi": 0.04,
}
PROVIDERS = {"upi_fast": 0.50, "cardline": 0.24, "walletly": 0.16, "netpay": 0.10}
CATEGORIES = {
    "Fruit and vegetables": (20, 180),
    "Dairy and eggs": (25, 220),
    "Snacks": (10, 250),
    "Beverages": (20, 300),
    "Household": (40, 600),
    "Personal care": (50, 700),
}
STORES_PER_CITY = 6
PRODUCTS = 180
NORMAL_FAILURE_RATE = 0.03
LATE_SHARE = 0.20
RETURN_CHANCE = {"on_time": 0.58, "late": 0.36}  # the effect the "slow delivery" question should find
# Share of a day's orders in each IST hour: a lunch bump and an evening peak.
HOURS = [1, 1, 0, 0, 0, 1, 3, 5, 6, 6, 6, 7, 8, 7, 5, 5, 6, 8, 11, 13, 12, 9, 5, 2]


@dataclass(frozen=True)
class Store:
    store_id: str
    store_name: str
    city: str
    promised_minutes: int


@dataclass(frozen=True)
class Product:
    product_id: int
    product_name: str
    category: str
    price: Decimal


@dataclass(frozen=True)
class Customer:
    customer_id: int
    customer_name: str
    email: str
    city: str
    segment: str


@dataclass(frozen=True)
class Item:
    product_id: int
    quantity: int
    unit_price: Decimal


@dataclass(frozen=True)
class Payment:
    at: datetime
    provider: str
    succeeded: bool


@dataclass(frozen=True)
class Order:
    order_id: int
    customer_id: int
    store: Store
    placed_at: datetime
    items: tuple[Item, ...]
    discount: Decimal
    amount: Decimal
    payments: tuple[Payment, ...]
    packed_at: datetime | None = None
    dispatched_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    refunded_at: datetime | None = None
    refund_amount: Decimal = Decimal(0)

    @property
    def is_late(self) -> bool:
        return self.delivered_at is not None and self.delivered_at - self.placed_at > timedelta(
            minutes=self.store.promised_minutes
        )


@dataclass(frozen=True)
class Spike:
    """Payments through one provider in one city start failing."""

    city: str
    provider: str
    start: datetime
    end: datetime
    failure_rate: float = 0.6

    def hits(self, city: str, provider: str, at: datetime) -> bool:
        return (city, provider) == (self.city, self.provider) and self.start <= at < self.end


@dataclass(frozen=True)
class SilentStore:
    """One store stops receiving orders."""

    store_id: str
    start: datetime

    def hits(self, store_id: str, at: datetime) -> bool:
        return store_id == self.store_id and at >= self.start


class World:
    """Stores, products and customers. The same seed always gives the same world."""

    def __init__(self, seed: int = 7, customers: int = 6000):
        self.seed = seed
        rng = random.Random(f"{seed}|world")
        self.stores = [
            Store(f"S{n:03d}", f"{city} {i + 1}", city, rng.choice([12, 15, 20]))
            for n, (city, i) in enumerate(((c, i) for c in CITIES for i in range(STORES_PER_CITY)), start=1)
        ]
        self.stores_in = {c: [s for s in self.stores if s.city == c] for c in CITIES}
        self.products = []
        for pid in range(1, PRODUCTS + 1):
            category = list(CATEGORIES)[pid % len(CATEGORIES)]
            low, high = CATEGORIES[category]
            self.products.append(Product(pid, f"{category} item {pid}", category, Decimal(rng.randint(low, high))))
        cities = rng.choices(list(CITIES), list(CITIES.values()), k=customers)
        self.customers = [
            Customer(
                cid,
                f"Customer {cid}",
                f"customer{cid}@example.com",
                city,
                rng.choices(["regular", "student", "family"], [5, 2, 3])[0],
            )
            for cid, city in enumerate(cities, start=1)
        ]


def business_date(at: datetime) -> date:
    return at.astimezone(IST).date()


def simulate_history(
    world: World,
    first_day: date,
    days: int,
    provider_failure_rates: dict[str, float] | None = None,
) -> list[Order]:
    """Every customer signs up during the window; after each order they may come back."""
    if days <= 0:
        raise ValueError(f"days must be positive, got {days}")
    start = datetime(first_day.year, first_day.month, first_day.day, tzinfo=IST).astimezone(UTC)
    end = start + timedelta(days=days)
    drafts = []
    for customer in world.customers:
        rng = random.Random(f"{world.seed}|{start:%Y%m%d}|{customer.customer_id}")
        at = _shopping_time(rng, start + timedelta(days=rng.randrange(days)))
        while at < end:
            draft = _order(world, rng, customer, at, spike=None, provider_failure_rates=provider_failure_rates)
            drafts.append(draft)
            chance = RETURN_CHANCE["late" if draft.is_late else "on_time"]
            if draft.delivered_at is None or rng.random() >= chance:
                break
            at = _shopping_time(rng, at + timedelta(days=1 + rng.expovariate(1 / 8)))
    return _number(drafts, start)


def simulate_live(
    world: World,
    start: datetime,
    end: datetime,
    orders_per_minute: float,
    spike: Spike | None = None,
    silent: SilentStore | None = None,
    provider_failure_rates: dict[str, float] | None = None,
) -> list[Order]:
    """A steady stream. Orders begin 45 minutes early so deliveries are already in progress at `start`."""
    if orders_per_minute <= 0:
        raise ValueError(f"orders_per_minute must be positive, got {orders_per_minute}")
    arrivals = random.Random(f"{world.seed}|{start.isoformat()}|arrivals")
    drafts, at = [], start - timedelta(minutes=45)
    while True:
        at += timedelta(minutes=arrivals.expovariate(orders_per_minute))
        if at >= end:
            break
        # Each order has its own random stream, so a fault changes only the orders it targets.
        rng = random.Random(f"{world.seed}|{start.isoformat()}|{len(drafts)}")
        drafts.append(_order(world, rng, rng.choice(world.customers), at, spike, provider_failure_rates))
    orders = _number(drafts, start)
    return [o for o in orders if not (silent and silent.hits(o.store.store_id, o.placed_at))]


def _shopping_time(rng: random.Random, day: datetime) -> datetime:
    local = day.astimezone(IST)
    hour = rng.choices(range(24), HOURS)[0]
    local = local.replace(hour=hour, minute=rng.randrange(60), second=rng.randrange(60), microsecond=0)
    return local.astimezone(UTC)


def _number(drafts: list[Order], start: datetime) -> list[Order]:
    base = int(start.timestamp()) // 60 * 1_000_000  # ids from different runs cannot collide
    drafts.sort(key=lambda o: (o.placed_at, o.customer_id))
    return [replace(o, order_id=base + n) for n, o in enumerate(drafts, start=1)]


def _order(
    world: World,
    rng: random.Random,
    customer: Customer,
    at: datetime,
    spike: Spike | None,
    provider_failure_rates: dict[str, float] | None = None,
) -> Order:
    store = rng.choice(world.stores_in[customer.city])
    items = tuple(
        Item(p.product_id, rng.choices([1, 2, 3], [7, 2, 1])[0], p.price)
        for p in rng.sample(world.products, rng.randint(1, 6))
    )
    value = sum((i.quantity * i.unit_price for i in items), Decimal(0))
    discount = (value * rng.choice([0, 0, 0, 5, 10]) / 100).quantize(Decimal("0.01"))
    common = dict(
        order_id=0,
        customer_id=customer.customer_id,
        store=store,
        placed_at=at,
        items=items,
        discount=discount,
        amount=value - discount,
    )

    provider = rng.choices(list(PROVIDERS), list(PROVIDERS.values()))[0]
    base_rate = (
        provider_failure_rates.get(provider, NORMAL_FAILURE_RATE) if provider_failure_rates else NORMAL_FAILURE_RATE
    )
    payments, paid_at = [], at + timedelta(seconds=rng.uniform(2, 20))
    while True:
        rate = base_rate
        if spike and spike.hits(store.city, provider, paid_at):
            rate = spike.failure_rate
        payments.append(Payment(paid_at, provider, rng.random() >= rate))
        if payments[-1].succeeded or len(payments) == 2 or rng.random() > 0.7:
            break
        paid_at += timedelta(seconds=rng.uniform(15, 60))  # the customer tries once more
    if not payments[-1].succeeded:
        cancelled = paid_at + timedelta(seconds=30)
        return Order(**common, payments=tuple(payments), cancelled_at=cancelled)

    late = rng.random() < LATE_SHARE
    minutes = store.promised_minutes * (rng.uniform(1.1, 2.2) if late else rng.uniform(0.5, 0.98))
    delivered = at + timedelta(minutes=minutes)
    order = dict(
        payments=tuple(payments),
        packed_at=paid_at + (delivered - paid_at) * 0.3,
        dispatched_at=paid_at + (delivered - paid_at) * 0.4,
        delivered_at=delivered,
    )
    if rng.random() < (0.05 if late else 0.015):
        share = rng.choice([Decimal("0.5"), Decimal(1)])
        order["refunded_at"] = delivered + timedelta(hours=rng.uniform(1, 60))
        order["refund_amount"] = (common["amount"] * share).quantize(Decimal("0.01"))
    return Order(**common, **order)
