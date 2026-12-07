from enum import StrEnum
from pydantic import BaseModel

class Station(StrEnum):
    GRILL = 'GRILL'
    SALADS = 'SALADS'
    DESERTS = 'DESERTS'

class Meal(StrEnum):
    CHEVAPI = 'CHEVAPI'
    PLJESKAVICA = 'PLJESKAVICA'
    SHOPSKA = 'SHOPSKA'
    GREEK = 'GREEK'
    PANCAKES = 'PANCAKES'
    BAKLAVES = 'BAKLAVES'

MENU = {
    Meal.CHEVAPI : (Station.GRILL, 8),
    Meal.PLJESKAVICA: (Station.GRILL, 10),
    Meal.SHOPSKA: (Station.SALADS, 4),
    Meal.GREEK: (Station.SALADS, 4),
    Meal.PANCAKES: (Station.DESERTS, 6),
    Meal.BAKLAVES: (Station.DESERTS, 3)
}

class Entry(BaseModel):
    table: int
    meal: Meal

class PrepMeal(BaseModel):
    table: int
    meal: Meal
    cook: str