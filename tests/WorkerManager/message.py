from enum import StrEnum
from typing import Optional

from pydantic import BaseModel

class Operation(StrEnum):
    ADDITION = '+'
    SUBTRACTION = '-'
    MULTIPLICATION = '*'
    DIVISION = '/'

class Question(BaseModel):
    id: int
    worker: Optional[int]
    operation: Operation
    a: int
    b: int

    def calculate(self):
        match self.operation:
            case Operation.ADDITION:
                return self.a + self.b
            case Operation.SUBTRACTION:
                return self.a - self.b
            case Operation.MULTIPLICATION:
                return self.a * self.b
            case Operation.DIVISION:
                return self.a // self.b

    def whom(self):
        return f"worker {self.worker}" if self.worker is not None else f"specialist for {self.operation}"

    def __str__(self):
        return f"#{self.id}: {self.a} {self.operation} {self.b}"

class Answer(BaseModel):
    question: Question
    result: int
    worker: int