from typing import Optional
from pydantic import BaseModel

class Call(BaseModel):
    customer: str
    adress: str

class Response(BaseModel):
    driver: Optional[str] = None
    minutes: Optional[int] = None

    def __str__(self):
        if self.driver is None:
            return 'No available drivers'
        return f'Driver {self.driver} is arriving in {self.minutes} mins'