from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.rate_limit import limit_by_ip
from app.core.security import (
    ActorContext,
    ActorRole,
    create_access_token,
    get_current_actor,
    hash_password,
    verify_password,
)
from app.infra.db import get_db
from app.models.actor import Actor
from app.schemas.auth import ActorOut, AuthResponse, LoginRequest, RegisterRequest

router = APIRouter(prefix="/api/auth", tags=["auth"])

# Slows password guessing, and each attempt costs a deliberately expensive Argon2 hash.
auth_limit = Depends(limit_by_ip("auth", "rate_limit_auth_per_minute"))


UNKNOWN_USER_HASH = hash_password("no account has this password")


def _to_actor_out(actor: Actor) -> ActorOut:
    return ActorOut(
        id=actor.id,
        role=actor.role,
        name=actor.name,
        email=actor.email,
        capacity=actor.capacity,
        active_load=actor.active_load,
    )


@router.post(
    "/register",
    response_model=AuthResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[auth_limit],
)
async def register(
    payload: RegisterRequest,
    db: AsyncSession = Depends(get_db),
) -> AuthResponse:
    role = ActorRole(payload.role)
    actor = Actor(
        role=role.value,
        name=payload.name,
        email=str(payload.email),
        password_hash=hash_password(payload.password),
        capacity=payload.capacity if role == ActorRole.RIDER else 1,
        active_load=0,
        lat=payload.lat,
        lng=payload.lng,
    )
    db.add(actor)
    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="EMAIL_EXISTS",
            message="An account with this email already exists",
        ) from exc

    await db.refresh(actor)
    token = create_access_token(actor.id, role)
    return AuthResponse(token=token, actor=_to_actor_out(actor))


@router.post("/login", response_model=AuthResponse, dependencies=[auth_limit])
async def login(
    payload: LoginRequest,
    db: AsyncSession = Depends(get_db),
) -> AuthResponse:
    result = await db.execute(select(Actor).where(Actor.email == str(payload.email)))
    actor = result.scalar_one_or_none()
    # Always verify against some hash, so timing does not reveal which emails exist.
    stored_hash = actor.password_hash if actor and actor.password_hash else UNKNOWN_USER_HASH
    password_ok = verify_password(payload.password, stored_hash)
    if actor is None or actor.password_hash is None or not password_ok:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_CREDENTIALS",
            message="Invalid email or password",
        )

    role = ActorRole(actor.role)
    token = create_access_token(actor.id, role)
    return AuthResponse(token=token, actor=_to_actor_out(actor))


@router.get("/me", response_model=ActorOut)
async def me(
    current: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> ActorOut:
    result = await db.execute(select(Actor).where(Actor.id == current.id))
    actor = result.scalar_one_or_none()
    if actor is None:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="UNAUTHORIZED",
            message="Actor no longer exists",
        )
    return _to_actor_out(actor)
