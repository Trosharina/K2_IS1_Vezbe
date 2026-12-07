import datetime
from enum import StrEnum
from typing import Optional
from pydantic import BaseModel

class Category(StrEnum):
    ANNOUNECMENTS = 'ANNOUNECMENTS'
    STANDARD = 'STANDARD'
    IMPORTANT = 'IMPORTANT'

class News(BaseModel):
    editor: str
    category: Category
    title: str
    time: datetime.datetime

    def __str__(self):
        return f"[{self.category}] {self.title} (editor: {self.editor}, {self.time:%H:%M:%S})"

class ArchiveRequests(BaseModel):
    category: Optional[Category] = None

class ArchiveResponses(BaseModel):
    news: list[News]