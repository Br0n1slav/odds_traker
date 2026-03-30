import asyncio
import time

from func import DB, Parser


async def run_parallel(parser: Parser):
    await parser.run_parsing()


async def main():
    db = DB()
    p = Parser(db, is_live=True, sport=1)
    p2 = Parser(db, is_live=False, sport=1)
    await db.init_db()

    finished = await db.pool.fetch(f"SELECT match_pk FROM matches WHERE start_time < {int(time.time() - 3600 * 24 * 2)}")

    tasks = []
    for i in finished:
        tasks.append(asyncio.create_task(db.add_to_archive(i['match_pk'])))
    print(f"{len(tasks)=}")
    await asyncio.gather(*tasks)
    print('Законченные окончены')
    await db.ensure_integrity()
    await db.load_cash()

    tasks = [
        asyncio.create_task(run_parallel(p)),
        asyncio.create_task(run_parallel(p2)),
    ]

    print(f'Количество парсеров: {len(tasks)}')
    await asyncio.gather(*tasks)

if __name__ == '__main__':
    if __import__('platform').system() == 'Windows':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    while 1:
        try:
            asyncio.run(main())
        except OSError:  # Инет лег
            time.sleep(30)
            print('Инет лег')
            asyncio.run(main())