from DATABASE.database import Database
from DATABASE.postgresql.repositories.penalties import PenaltyRepository

class PenaltyService:
    async def update_penalties_on_db(self):
        async with Database() as connection:
            repository = PenaltyRepository(connection)
            await repository.update_penalties()
