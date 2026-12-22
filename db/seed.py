from __future__ import annotations

import uuid
from decimal import Decimal

from pwdlib import PasswordHash
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from db.models import Carrier, Category, Customer, Product, UserRole
from db.session import SessionLocal


SEED_NAMESPACE = uuid.UUID("f71c6aa1-7ac5-4dfd-8c8c-72e6e5bb2e10")
DEMO_PASSWORD = "DemoPassword!2026"
password_hasher = PasswordHash.recommended()

CATEGORY_DATA = (
    ("Home & Kitchen", "Practical products for home and kitchen use."),
    ("Beauty", "Personal care, cosmetics, and wellness products."),
    ("Electronics", "Everyday consumer electronics and accessories."),
    ("Sports", "Equipment and accessories for active lifestyles."),
    ("Books", "Books, learning materials, and creative media."),
)

CARRIER_DATA = (
    ("BlueRoute", "support@blueroute.example", "+1-555-0101"),
    ("EagleCourier", "support@eaglecourier.example", "+1-555-0102"),
    ("NorthStar Logistics", "support@northstar.example", "+1-555-0103"),
    ("ParcelBridge", "support@parcelbridge.example", "+1-555-0104"),
    ("SwiftShip", "support@swiftship.example", "+1-555-0105"),
)

CUSTOMER_CITIES = (
    ("Amelia Martin", "Montreal"),
    ("Noah Bernard", "Paris"),
    ("Sofia Laurent", "Lyon"),
    ("Lucas Moreau", "Brussels"),
    ("Emma Dubois", "Toronto"),
    ("Adam Rousseau", "Casablanca"),
    ("Mia Lefevre", "Vancouver"),
    ("Hugo Fontaine", "Marseille"),
    ("Chloe Girard", "Geneva"),
    ("Leo Mercier", "London"),
    ("Sarah Bonnet", "Madrid"),
    ("Ethan Chevalier", "Berlin"),
    ("Nina Perrin", "Amsterdam"),
    ("Gabriel Robin", "Lisbon"),
    ("Lina Gauthier", "Dublin"),
    ("Louis Masson", "Milan"),
    ("Iris Henry", "Tokyo"),
    ("Oscar Andre", "New York"),
    ("Jade Legrand", "Sydney"),
    ("Arthur Roy", "Stockholm"),
)


def _stable_uuid(value: str) -> uuid.UUID:
    return uuid.uuid5(SEED_NAMESPACE, value)


def _get_or_create(
    session: Session,
    model: type,
    identity: dict[str, object],
    values: dict[str, object],
) -> tuple[object, bool]:
    statement = select(model).filter_by(**identity)
    instance = session.scalar(statement)
    if instance is not None:
        return instance, False
    instance = model(**identity, **values)
    session.add(instance)
    session.flush()
    return instance, True


def seed_database() -> dict[str, int]:
    """Insert deterministic development reference data without duplicates."""

    inserted = {"customers": 0, "categories": 0, "products": 0, "carriers": 0}
    with SessionLocal.begin() as session:
        categories: dict[str, Category] = {}
        for name, description in CATEGORY_DATA:
            category, created = _get_or_create(
                session,
                Category,
                {"name": name},
                {
                    "category_id": _stable_uuid(f"category:{name}"),
                    "description": description,
                },
            )
            categories[name] = category
            inserted["categories"] += int(created)

        for index, (name, city) in enumerate(CUSTOMER_CITIES, start=1):
            email = f"customer{index:02d}@example.test"
            desired_role = (
                UserRole.ADMIN.value if index == 1
                else UserRole.MANAGER.value if index == 2
                else UserRole.CUSTOMER.value
            )
            customer, created = _get_or_create(
                session,
                Customer,
                {"email": email},
                {
                    "customer_id": _stable_uuid(f"customer:{email}"),
                    "name": name,
                    "password_hash": password_hasher.hash(DEMO_PASSWORD),
                    "role": desired_role,
                    "phone": f"+1-555-{index:04d}",
                    "city": city,
                    "address": f"{100 + index} Market Street",
                },
            )
            if customer.role != desired_role:
                customer.role = desired_role
            inserted["customers"] += int(created)

        for name, email, phone in CARRIER_DATA:
            _, created = _get_or_create(
                session,
                Carrier,
                {"name": name},
                {
                    "carrier_id": _stable_uuid(f"carrier:{name}"),
                    "contact_email": email,
                    "contact_phone": phone,
                },
            )
            inserted["carriers"] += int(created)

        for category_index, (category_name, _) in enumerate(CATEGORY_DATA, start=1):
            for product_index in range(1, 11):
                sku = f"SKU-{category_index:02d}-{product_index:02d}"
                _, created = _get_or_create(
                    session,
                    Product,
                    {"sku": sku},
                    {
                        "product_id": _stable_uuid(f"product:{sku}"),
                        "category_id": categories[category_name].category_id,
                        "name": f"{category_name} Item {product_index}",
                        "description": f"Development catalog item {sku}.",
                        "price": Decimal(f"{12 + product_index * 3 + category_index * 2}.99"),
                        "weight": Decimal(f"{0.25 + product_index * 0.15:.2f}"),
                        "stock_quantity": 25 + product_index * 5,
                    },
                )
                inserted["products"] += int(created)

    return inserted


def database_counts() -> dict[str, int]:
    from db.models import Carrier, Category, Customer, Product

    with SessionLocal() as session:
        return {
            "customers": session.scalar(select(func.count()).select_from(Customer)) or 0,
            "categories": session.scalar(select(func.count()).select_from(Category)) or 0,
            "products": session.scalar(select(func.count()).select_from(Product)) or 0,
            "carriers": session.scalar(select(func.count()).select_from(Carrier)) or 0,
        }
