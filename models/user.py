# Pydantic models
from typing import Optional

from pydantic import BaseModel


class UserSettingsUpdate(BaseModel):
    displayName: Optional[str] = None
    fioApiKey: Optional[str] = None
    prunplannerApiKey: Optional[str] = None


class UserSettingsOut(BaseModel):
    username: str
    displayName: Optional[str] = None
    companyName: Optional[str] = None
    companyCode: Optional[str] = None
    isVerified: bool
    isSynchronized: bool
    fioApiKey: Optional[str] = None
    prunplannerApiKey: Optional[str] = None
