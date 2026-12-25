"""Create the four demo logins listed in the README. Safe to run repeatedly.

    uv run python -m scripts.seed_demo

These credentials are public on purpose: they let reviewers try every role on a demo
deployment that holds no real data. Do not run this against anything that does.
"""

import asyncio

from sqlalchemy import select

from app.core.security import hash_password
from app.infra.db import SessionLocal, dispose_engine
from app.models.actor import Actor

DEMO_PASSWORD = "tomato-demo-2026"
DEMO_ROLES = ("customer", "restaurant", "rider", "admin")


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
    await dispose_engine()


if __name__ == "__main__":
    asyncio.run(main())
