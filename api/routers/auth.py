"""POST /auth/token -- OAuth2 password flow backed by the Postgres users table."""

from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordRequestForm
from pydantic import BaseModel

from api.deps import SettingsDep, get_current_user, login_rate_limit, pg_query
from shared.config import Settings
from shared.security import issue_token, verify_password

log = logging.getLogger("pulsestream.api.auth")
router = APIRouter(tags=["auth"])


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"


class UserInfo(BaseModel):
    username: str
    role: str


@router.post("/token", response_model=Token)
def login(
    request: Request,
    form: OAuth2PasswordRequestForm = Depends(),
    settings: Settings = SettingsDep,
    _rl: None = Depends(login_rate_limit),
) -> Token:
    """Validate credentials against the Postgres `users` table and mint a JWT."""
    rows = pg_query(
        "SELECT username, password_hash, role FROM users WHERE username = %s",
        (form.username,),
    )
    if not rows or not verify_password(form.password, rows[0]["password_hash"]):
        log.warning("failed login attempt username=%s", form.username)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = issue_token(rows[0]["username"], rows[0]["role"], settings.api_jwt_secret)
    return Token(access_token=token)


@router.get("/me", response_model=UserInfo)
def whoami(user: dict = Depends(get_current_user)) -> UserInfo:
    """Echo the authenticated user's identity and role."""
    return UserInfo(username=user["username"], role=user["role"])
