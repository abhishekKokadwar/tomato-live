"""Restaurant menus: the server-side source of item prices."""

from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.security import ActorContext, ActorRole, require_roles
from app.infra.db import get_db
from app.models.actor import Actor
from app.models.menu import MenuItem
from app.schemas.menu import MenuIn, MenuItemOut, MenuOut

router = APIRouter(prefix="/api/restaurants", tags=["restaurants"])


async def _load_restaurant(db: AsyncSession, restaurant_id: UUID, *, lock: bool = False) -> None:
    stmt = select(Actor.id).where(
        Actor.id == restaurant_id, Actor.role == ActorRole.RESTAURANT.value
    )
    if await db.scalar(stmt.with_for_update() if lock else stmt) is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="RESTAURANT_NOT_FOUND",
            message="Restaurant not found",
        )


def _to_menu_out(restaurant_id: UUID, items: list[MenuItem]) -> MenuOut:
    return MenuOut(
        restaurant_id=restaurant_id,
        items=[
            MenuItemOut(id=i.id, name=i.name, price=float(i.price), available=i.available)
            for i in sorted(items, key=lambda item: item.name)
        ],
    )


@router.get("/{restaurant_id}/menu", response_model=MenuOut)
async def get_menu(restaurant_id: UUID, db: AsyncSession = Depends(get_db)) -> MenuOut:
    """Public: anyone can browse a menu."""
    await _load_restaurant(db, restaurant_id)
    items = await db.scalars(select(MenuItem).where(MenuItem.restaurant_id == restaurant_id))
    return _to_menu_out(restaurant_id, list(items))


@router.put("/{restaurant_id}/menu", response_model=MenuOut)
async def replace_menu(
    restaurant_id: UUID,
    payload: MenuIn,
    current: ActorContext = Depends(require_roles(ActorRole.RESTAURANT, ActorRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> MenuOut:
    """Replace the whole menu. Items that keep their name keep their id."""
    if current.role == ActorRole.RESTAURANT and current.id != restaurant_id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="Restaurants can only edit their own menu",
        )
    # Locking the restaurant makes two simultaneous edits run one after the other.
    await _load_restaurant(db, restaurant_id, lock=True)
    rows = await db.scalars(select(MenuItem).where(MenuItem.restaurant_id == restaurant_id))
    existing = {row.name: row for row in rows}

    kept: list[MenuItem] = []
    for item in payload.items:
        row = existing.pop(item.name, None)
        if row is None:
            row = MenuItem(restaurant_id=restaurant_id, name=item.name)
            db.add(row)
        row.price, row.available = item.price, item.available
        kept.append(row)
    for removed in existing.values():
        await db.delete(removed)
    await db.commit()
    return _to_menu_out(restaurant_id, kept)
