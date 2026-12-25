"""Create the four demo logins listed in the README. Safe to run repeatedly.

    uv run python -m scripts.seed_demo

These credentials are public on purpose: they let reviewers try every role on a demo
deployment that holds no real data. Do not run this against anything that does.
"""

import asyncio
from decimal import Decimal

from sqlalchemy import select

from app.core.security import hash_password
from app.infra.db import SessionLocal, dispose_engine
from app.models.actor import Actor
from app.models.menu import MenuItem

DEMO_PASSWORD = "tomato-demo-2026"
DEMO_ROLES = ("customer", "restaurant", "rider", "admin")
DEMO_MENU = {"Veg Biryani": "220.00", "Masala Dosa": "120.50", "Filter Coffee": "45.00"}


async def main() -> None:
    async with SessionLocal() as db:
        for role in DEMO_ROLES:
            email = f"{role}@demo.tomato.example.com"
            if await db.scalar(select(Actor.id).where(Actor.email == email)):
                print(f"exists  {email}")
                continue
            db.add(
                Actor(
                    role=role,
                    name=f"Demo {role}",
                    email=email,
                    password_hash=hash_password(DEMO_PASSWORD),
                    capacity=2 if role == "rider" else 1,
                    active_load=0,
                    lat=12.9716,
                    lng=77.5946,
                )
            )
            print(f"created {email}")
        await db.commit()

        restaurant_id = await db.scalar(
            select(Actor.id).where(Actor.email == "restaurant@demo.tomato.example.com")
        )
        has_menu = select(MenuItem.id).where(MenuItem.restaurant_id == restaurant_id).limit(1)
        if await db.scalar(has_menu) is None:
            db.add_all(
                MenuItem(restaurant_id=restaurant_id, name=name, price=Decimal(price))
                for name, price in DEMO_MENU.items()
            )
            await db.commit()
            print("created demo menu")
    await dispose_engine()


if __name__ == "__main__":
    asyncio.run(main())
