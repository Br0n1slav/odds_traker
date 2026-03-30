import asyncio
import json
import os
import random
import time
from time import monotonic
from urllib.parse import urlparse
from traceback import print_exc
import aiohttp
import asyncpg
import brotli
import requests

_statuses = []
LAST_CHECK_INTEGRITY_TIME = time.time()

BASE_INDICATORS = {
    'min_value': None,
    'max_value': None,
    'max_value_time': 0,
    'min_value_time': 0,
    'drops_count': 0,
    'blocks_count': 0,  # Хотя можно и None, потому что он не встречается для трендов
    'is_favourite': None,
    'open_time': 0,
    'last_upd_time': 0,
    'is_block': None,
    'is_empty': False,
}


def get_time_now():
    return int(time.time())


async def send_sig(cell_id):
    # TODO: реализовать отправку сигнала в Telegram
    print(f"{cell_id=}")
    await asyncio.sleep(1)


base_headers = {
    'accept': 'application/json, text/plain, */*',
    'accept-language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
    'cache-control': 'no-cache',
    'content-type': 'application/json',
    'cookie': os.getenv('XBET_COOKIE', ''),
    'is-srv': 'false',
    'pragma': 'no-cache',
    'priority': 'u=1, i',
    'sec-ch-ua': '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'sec-fetch-site': 'same-origin',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
    'x-hd': os.getenv('XBET_XHD', ''),
    'x-requested-with': 'XMLHttpRequest',
    'x-svc-source': '__BETTING_APP__',
}

# Лиги которые вообще не записываются никуда
stop_leagues = {2055846: 'Division 4x4', 2055972: 'BudnesLiga LFL 5x5', 2541212: 'USSR. Division 3x3',
                2120110: 'ACL Indoor', 2390706: 'Short Football D1', 2130174: 'Short Football 2x2 L2',
                2101142: 'Short Football 4x4 L2', 2316222: 'Short Football 3x3 L2', 2172323: 'Short Football 5x5 L1',
                2055906: 'Short Football 2x2', 2486097: 'Short Football 3x3 L1',
                2763982: 'FIFA 25. Amateur daily league', 2590430: 'MLS+', 2059891: 'Short Football 4x4',
                2498899: 'FIFA 23. Volta daily league', 2723079: 'FIFA 24. Cyber League',
                2055922: 'Short Football 3x3', 1413697: 'Enhanced Daily Specials',
                2484323: 'Subsoccer',
                2809690: 'England. Premier League. Team vs Player',
                2706692: 'uefa-champions-league-team-vs-player',
                }


class DB:
    def __init__(self, pool: asyncpg.Pool = None):
        self.pool = pool
        self.config = {
            'database': os.getenv('DB_NAME'),
            'user': os.getenv('DB_USER'),
            'password': os.getenv('DB_PASSWORD'),
            'host': os.getenv('DB_HOST'),
        }
        
        self.last_check_integrity_time = time.time()
        # Cashes
        self.match_identifiers = {}  # match_ident -> [[]]
        self.matches = {}  # match_pk -> {'start_time': start_time, 'is_live': is_live, 'status': status}
        self.match_games = {}  # match_pk -> game_type -> {'pk_game_id': pk_game_id, 'game_id_history': {game_id}}
        self.init_odds = {}
        self.cells = {}  # pk_game_id -> cell_ident -> cell_id
        self.events = {}  # pk_game_id -> events_dict

        self.odds = {}  # cell_id -> odd
        self.indicators = {}  # cell_id -> indicators_dict

        # SERIAL values
        self.max_cell_id = 0  # В load_cash учесть это
        self.max_match_pk = 0  # В load_cash учесть это
        self.max_pk_game_id = 0  # В load_cash учесть это

        self.test_log = set()
        self.finished_matches = set()
        self.coming_soon_waiting_finished = set()

    async def exec_command(self, command, *arg):
        try:
            if arg:
                await self.pool.execute(command, *arg)
            else:
                await self.pool.execute(command)
        except Exception as e:
            print(command[:500])
            requests.get(
                f"https://api.telegram.org/bot{os.getenv('TELEGRAM_TOKEN')}/sendMessage?chat_id={os.getenv('TELEGRAM_CHAT_ID')}&text={e}".replace(
                    ' ', '_'))

            if time.time() - self.last_check_integrity_time >= 300:
                self.last_check_integrity_time = time.time()
                await self.ensure_integrity()

            await asyncio.sleep(5)

        # TODO: после окончания матча удалять его из кэша и отправлять алерт

    async def eval_command(self, command, *arg, fetchall=False, fetchone=True, _json=False, to_tuple=True):
        if fetchall: fetchone = False
        if arg:
            if fetchone:
                data = await self.pool.fetchrow(command, *arg)
            else:
                data = await self.pool.fetch(command, *arg)

        else:
            if fetchone:
                data = await self.pool.fetchrow(command)
            else:
                data = await self.pool.fetch(command)

        if not data:
            return {} if fetchone else []

        if _json:
            data = [dict(i) for i in data] if isinstance(data, list) else dict(data)
        else:
            if to_tuple:
                data = [tuple(i) if len(i) > 1 else tuple(i)[0] for i in data] if isinstance(data, list) else dict(data)

        return data

    async def create_tables(self):
        query = ''

        query += """
        CREATE TABLE IF NOT EXISTS leagues (
            id INT PRIMARY KEY,
            name VARCHAR,
            country VARCHAR
        );
        """

        query += """
        CREATE TABLE IF NOT EXISTS matches (
            match_pk SERIAL PRIMARY KEY,
            match_name TEXT,
            league_id INT,
            team1_id INT,
            team2_id INT,
            start_time INT,
            status TEXT,
            UNIQUE(league_id, team1_id, team2_id, start_time)
        );
        """

        query += """
        CREATE TABLE IF NOT EXISTS match_games (
            pk_game_id SERIAL PRIMARY KEY, -- чтобы в ссылке не менялась
            match_pk INT,
            game_type TEXT,
            game_id_history INT[],
            score TEXT,
            score_upd_time INT,
            main_total FLOAT,
            main_handicap FLOAT,
            favourite CHAR,
            CONSTRAINT fk_match_pk FOREIGN KEY (match_pk) REFERENCES matches (match_pk) ON DELETE CASCADE
        );
        """

        query += '''
    CREATE TABLE IF NOT EXISTS initial_odds (
            pk_game_id INT PRIMARY KEY, 
            init_p1 FLOAT,
            init_draw FLOAT,
            init_p2 FLOAT,
            init_total FLOAT,
            init_handicap FLOAT
        );

        '''

        query += """
        CREATE TABLE IF NOT EXISTS events (
            pk_game_id INT,
            event_name TEXT,
            event_value TEXT,
            time INT,
            CONSTRAINT fk_pk_game_id FOREIGN KEY (pk_game_id) REFERENCES match_games (pk_game_id) ON DELETE CASCADE

        );
        CREATE INDEX IF NOT EXISTS events_idx ON events(pk_game_id);
        """

        query += """
        CREATE TABLE IF NOT EXISTS cells (
            id INT PRIMARY KEY,
            market_name TEXT,
            cell_name TEXT,
            pk_game_id INT,
            UNIQUE(pk_game_id, market_name, cell_name),
            CONSTRAINT fk_game_id FOREIGN KEY (pk_game_id) REFERENCES match_games (pk_game_id) ON DELETE CASCADE
        );
        """

        query += """
        CREATE TABLE IF NOT EXISTS odds (
            cell_id INT,
            odd REAL,
            time INT,
            UNIQUE(cell_id, time),
            CONSTRAINT fk_cell_id FOREIGN KEY (cell_id) REFERENCES cells (id) ON DELETE CASCADE
        );
        """

        query += """
        CREATE TABLE IF NOT EXISTS live_time (
            pk_game_id INT,
            live_time SMALLINT,
            time INT
        );
        """

        query += '''
        CREATE TABLE IF NOT EXISTS indicators (
            cell_id INT PRIMARY KEY,
            min_value FLOAT,
            max_value FLOAT,
            max_value_time INT,
            min_value_time INT,
            drops_count SMALLINT,
            blocks_count SMALLINT,
            is_favourite BOOLEAN,
            open_time INT,
            last_upd_time INT,
            is_block BOOL,
            is_empty BOOL
        );'''
        query += """
        CREATE TABLE IF NOT EXISTS archive (
            match_pk INT PRIMARY KEY,
            match_name TEXT,
            team1_id INT,
            team2_id INT,
            league_id INT,
            start_time INT,
            pk_game_ids INT[],
            data BYTEA,
            date INT
        );
        """
        query += """
        CREATE TABLE IF NOT EXISTS signals (
            id SERIAL PRIMARY KEY,
            message_id INT,
            pk_game_id INT,
            cell_id INT,
            type TEXT,
            details JSONB,
            status TEXT NOT NULL DEFAULT 'wait',
            link TEXT,
            date_create INT,
            date_send INT
        );
        """

        query += """
CREATE TABLE IF NOT EXISTS betting (
    strategy TEXT, 
    message_id INT,
    pk_game_id INT, 
    market_name TEXT, 
    runner_name TEXT, 
    bet INT, 
    mult FLOAT, 
    result BOOL,
    date INT
)

        """

        await self.exec_command(query)

    def get_next_cell_id(self):
        self.max_cell_id += 1
        return self.max_cell_id

    def get_next_match_pk(self):
        self.max_match_pk += 1
        return self.max_match_pk

    def get_next_pk_game_id(self):
        self.max_pk_game_id += 1
        return self.max_pk_game_id

    async def load_cash(self):
        print('Загрузка кэша')
        s = time.monotonic()
        matches, events, match_games, cells, odds, indicators, live_times, initial_odds = await asyncio.gather(
            self.eval_command('SELECT match_pk, league_id, team1_id, team2_id, start_time, status FROM matches ',
                              fetchall=True),
            self.eval_command('SELECT pk_game_id, event_name, event_value FROM events ORDER BY time', fetchall=True),
            self.eval_command(
                'SELECT pk_game_id, match_pk, game_type, game_id_history, score, score_upd_time, main_total, main_handicap, favourite FROM match_games',
                fetchall=True),
            self.eval_command('SELECT id, market_name, cell_name, pk_game_id FROM cells', fetchall=True),
            self.eval_command('''
WITH RankedOdds AS (
    SELECT cell_id, odd,
        ROW_NUMBER() OVER (PARTITION BY cell_id ORDER BY time DESC) AS rnk
    FROM odds
)
SELECT cell_id, odd FROM RankedOdds WHERE rnk = 1;''', fetchall=True),
            self.eval_command('SELECT * FROM indicators', fetchall=True, to_tuple=False),
            self.eval_command('SELECT pk_game_id, max(live_time) FROM live_time GROUP BY pk_game_id', fetchall=True),
            self.eval_command(
                'SELECT pk_game_id, init_p1, init_draw, init_p2, init_total, init_handicap FROM initial_odds',
                fetchall=True),
        )
        time_now = get_time_now()
        for match_pk, league_id, team1_id, team2_id, start_time, status in matches:
            self.max_match_pk = max(match_pk, self.max_match_pk)
            is_live = time_now > start_time
            self.matches[match_pk] = {'start_time': start_time, 'is_live': is_live, 'status': status,
                                      'league_id': league_id}

            match_ident = f"{team1_id}+{team2_id}"
            if match_ident not in self.match_identifiers:
                self.match_identifiers[match_ident] = []
            self.match_identifiers[match_ident].append({'start_time': start_time, 'match_pk': match_pk,
                                                        'is_live': is_live, 'status': status})

        for pk_game_id, event_name, event_value in events:
            if pk_game_id not in self.events:
                self.events[pk_game_id] = {}
            # Перезаписываем по 100 раз. Нужно, чтобы оставить только последнее
            self.events[pk_game_id][event_name] = event_value

        for pk_game_id, match_pk, game_type, game_id_history, score, score_upd_time, main_total, main_handicap, favourite in match_games:
            self.max_pk_game_id = max(self.max_pk_game_id, pk_game_id)
            if match_pk not in self.match_games:
                self.match_games[match_pk] = {}

            if game_type not in self.match_games[match_pk]:
                self.match_games[match_pk][game_type] = {'pk_game_id': pk_game_id,
                                                         'game_id_history': set(game_id_history),
                                                         'score': score,
                                                         'score_upd_time': score_upd_time,
                                                         'main_total': main_total,
                                                         'main_handicap': main_handicap,
                                                         'favourite': favourite
                                                         }

        for cell_id, market_name, cell_name, pk_game_id in cells:
            if pk_game_id not in self.cells:
                self.cells[pk_game_id] = {}

            self.cells[pk_game_id][f"{market_name}+{cell_name}"] = cell_id
            self.max_cell_id = max(self.max_cell_id, abs(cell_id))

        for cell_id, odd in odds:
            self.odds[cell_id] = round(odd, 3) if odd else odd

        for indicators_data in indicators:
            indicators_data = dict(indicators_data)
            cell_id = indicators_data.pop('cell_id')
            self.indicators[cell_id] = indicators_data

        for pk_game_id, live_time in live_times:
            if pk_game_id in self.events:
                self.events[pk_game_id]['live_time'] = live_time

        for pk_game_id, init_p1, init_draw, init_p2, init_total, init_handicap in initial_odds:
            self.init_odds[pk_game_id] = {'init_p1': init_p1, 'init_draw': init_draw, 'init_p2': init_p2,
                                          'init_total': init_total, 'init_handicap': init_handicap}

        print(
            f"Загружен кэш {time.monotonic() - s:.2f} {len(f'{matches}{events}{match_games}{cells}{odds}') // 1000 // 1000}Mb")

    async def add_to_archive(self, match_pk, wait_time=0):
        await asyncio.sleep(wait_time)
        # Check
        if await self.pool.fetchval(f'SELECT 1 FROM archive WHERE match_pk = {match_pk}'):
            return

        matches_data = await self.pool.fetchrow(
            f"SELECT match_pk, match_name, league_id, team1_id, team2_id, start_time, status FROM matches WHERE match_pk = {match_pk}")

        match_name = matches_data['match_name']
        team1_id = matches_data['team1_id']
        team2_id = matches_data['team2_id']
        league_id = matches_data['league_id']
        start_time = matches_data['start_time']
        date = get_time_now()
        pk_game_ids = []
        archive_data = {'match_pk': match_pk, 'match_name': match_name,
                        'league_id': matches_data['league_id'], 'team1_id': matches_data['team1_id'],
                        'team2_id': matches_data['team2_id'], 'start_time': matches_data['start_time'],
                        'status': matches_data['status'],
                        'match_games': {},
                        }

        match_games_data = await self.pool.fetch(
            f"SELECT pk_game_id, match_pk, game_type, game_id_history FROM match_games WHERE match_pk = {match_pk}")

        for pk_game_id, match_pk, game_type, game_id_history in match_games_data:
            pk_game_ids.append(pk_game_id)

            _live_times = await self.pool.fetch(
                f'SELECT live_time, time FROM live_time WHERE pk_game_id = {pk_game_id}')
            live_times = [[live_time, real_time] for live_time, real_time in _live_times]
            live_times.sort(key=lambda x: x[-1])

            if pk_game_id not in archive_data['match_games']:
                archive_data['match_games'][pk_game_id] = {'pk_game_id': pk_game_id, 'match_pk': match_pk,
                                                           'game_type': game_type,
                                                           'game_id_history': game_id_history,
                                                           'markets': {},
                                                           'events': [],
                                                           'live_times': live_times,
                                                           }

        events_data = await self.pool.fetch(
            "SELECT pk_game_id, event_name, event_value, time FROM events WHERE pk_game_id = any($1)",
            list(archive_data['match_games'].keys()))

        for pk_game_id, event_name, event_value, event_time in events_data:
            archive_data['match_games'][pk_game_id]['events'].append([event_name, event_value, event_time])

        cells_data = await self.pool.fetch(
            "SELECT id, market_name, cell_name, pk_game_id FROM cells WHERE pk_game_id = any($1)",
            list(archive_data['match_games'].keys()))

        # TODO удаляем со всех переменных
        self.matches.pop(match_pk, None)
        self.match_games.pop(match_pk, None)
        for pk_game_id in pk_game_ids:
            self.cells.pop(pk_game_id, None)
            self.events.pop(pk_game_id, None)
            self.init_odds.pop(pk_game_id, None)

        cell_id_to_keys = {}

        for cell_id, market_name, cell_name, pk_game_id in cells_data:
            # TODO продолжаем удаление
            self.odds.pop(cell_id, None)
            self.indicators.pop(cell_id, None)

            cell_id_to_keys[cell_id] = [pk_game_id, market_name, cell_name]
            if market_name not in archive_data['match_games'][pk_game_id]['markets']:
                archive_data['match_games'][pk_game_id]['markets'][market_name] = {}

            if cell_name not in archive_data['match_games'][pk_game_id]['markets'][market_name]:
                # Подготовили список для кэфов
                archive_data['match_games'][pk_game_id]['markets'][market_name][cell_name] = []

        odds_data = await self.pool.fetch("SELECT cell_id, odd, time FROM odds WHERE cell_id = any($1)",
                                          list(cell_id_to_keys.keys()))

        for cell_id, odd, date in odds_data:
            pk_game_id, market_name, cell_name = cell_id_to_keys[cell_id]
            # Умножаем на 10, т.к. большинство чисел отбросят лишних точек и знаков
            archive_data['match_games'][pk_game_id]['markets'][market_name][cell_name].append(
                [round(odd, 3) if odd is not None else odd, date])

        j_data = json.dumps(archive_data, separators=(',', ':'))
        compress_data = brotli.compress(j_data.encode('utf8'))

        # Удаляем
        await self.exec_command(f"DELETE FROM matches WHERE match_pk = {match_pk}")
        await self.exec_command(f"DELETE FROM indicators WHERE cell_id = any($1)", list(cell_id_to_keys.keys()))
        await self.exec_command(f"DELETE FROM live_time WHERE pk_game_id = any($1)", pk_game_ids)
        await self.exec_command(f"DELETE FROM initial_odds WHERE pk_game_id = any($1)", pk_game_ids)

        print(f"INSERTER to archive {len(j_data) // 1000 // 8}Kb/{len(compress_data) // 1000 // 8}Kb")
        await self.exec_command(f'''
INSERT INTO archive (match_pk, match_name, team1_id, team2_id, league_id, start_time, pk_game_ids, data, date) 
VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9)
''', match_pk, match_name, team1_id, team2_id, league_id, start_time, pk_game_ids, compress_data, date)

    async def ensure_integrity(self):
        print('Проверка целостности базы...')
        check_matches = len(await self.eval_command('''
DELETE FROM matches
WHERE NOT EXISTS (
    SELECT 1
    FROM match_games
    WHERE matches.match_pk = match_games.match_pk
) RETURNING 0;
''', fetchall=True))

        check_events = len(await self.eval_command('''
DELETE FROM events
WHERE NOT EXISTS (
    SELECT 1
    FROM match_games
    WHERE events.pk_game_id = match_games.pk_game_id
) RETURNING 0;''', fetchall=True))

        check_match_games = len(await self.eval_command('''
DELETE FROM match_games
WHERE NOT EXISTS (
    SELECT 1
    FROM cells
    WHERE cells.pk_game_id = match_games.pk_game_id
) RETURNING 0;''', fetchall=True))

        check_cells = len(await self.eval_command('''
DELETE FROM cells
WHERE NOT EXISTS (
    SELECT 1
    FROM odds
    WHERE cells.id = odds.cell_id
) RETURNING 0;
''', fetchall=True))

        check_indicators = len(await self.eval_command('''
DELETE FROM indicators
WHERE NOT EXISTS (
    SELECT 1
    FROM cells
    WHERE cells.id = indicators.cell_id
) RETURNING 0;''', fetchall=True))

        check_live_time = len(await self.eval_command('''
        DELETE FROM live_time
        WHERE NOT EXISTS (
            SELECT 1
            FROM match_games
            WHERE match_games.pk_game_id = live_time.pk_game_id
        ) RETURNING 0;''', fetchall=True))

        if check_matches + check_events + check_match_games + check_cells + check_indicators + check_live_time == 0:
            print('Base integrity in 99%')
        else:
            print(
                f"{check_matches=}; {check_events=}; {check_match_games=}; {check_cells=}; {check_indicators=}; {check_live_time=}")

    async def init_db(self):
        print('Инициализация пула...')
        print(f"{self.config=}")
        self.pool = await asyncpg.create_pool(**self.config, max_inactive_connection_lifetime=10)
        await self.create_tables()
        db_name = self.config['database']
        db_size = (await self.eval_command(f"SELECT pg_size_pretty(pg_database_size('{db_name}')) as size"))['size']
        print(f'[INFO] Текущий размер базы {db_size}')

    @staticmethod
    def _parse_side_value(cell_name: str) -> tuple[str, float]:
        """Разбирает cell_name вида 'Over 2.5' -> ('Over', 2.5). Азиатские .25 округляем вниз."""
        side, raw_value = cell_name.split()
        value = float(raw_value)
        if str(value).endswith('.25'):
            value = int(value)
        return side, value

    @staticmethod
    def get_is_favourite(score, market_name, cell_name):
        s1, s2 = map(int, score.split(':'))

        if cell_name == 'Value':
            # Позже добавить обработку значений тоталов и фор
            return False

        if market_name == '1x2':
            return (s1 > s2 and cell_name == 'p1') or (s1 < s2 and cell_name == 'p2') or (
                s1 == s2 and cell_name == 'draw')

        elif market_name == 'Total':
            side, value = DB._parse_side_value(cell_name)
            return (side == 'Over' and s1 + s2 >= value) or (side == 'Under' and s1 + s2 <= value)

        elif market_name == 'Handicap':
            side, value = DB._parse_side_value(cell_name)
            return (side == '1' and s1 + value >= s2) or (side == '2' and s2 + value >= s1)

        elif market_name == 'Team total 1':
            side, value = DB._parse_side_value(cell_name)
            return (side == 'Over' and s1 >= value) or (side == 'Under' and s1 <= value)

        elif market_name == 'Team total 2':
            side, value = DB._parse_side_value(cell_name)
            return (side == 'Over' and s2 >= value) or (side == 'Under' and s2 <= value)

        elif market_name == 'Double chance':
            return (s1 != s2 and cell_name == '12') or (s1 >= s2 and cell_name == '1x') or (
                s2 >= s1 and cell_name == '2x')

        elif market_name == '' \
                            '':
            return s1 > 0 and s2 > 0

        else:
            # TODO: добавить обработку нового market_name
            print(f"Неизвестный исход: {market_name=}; {cell_name=}; {score=}")

        return None

    def __set_new_match_pk(self, match_ident, start_time, is_live, status, game_id):
        match_pk = self.get_next_match_pk()
        if match_ident not in self.match_identifiers:
            self.match_identifiers[match_ident] = []

        self.match_identifiers[match_ident].append(
            {'start_time': start_time, 'is_live': is_live, 'match_pk': match_pk, 'status': status, 'game_id': game_id})
        return match_pk

    def add_log_ident(self, log):
        if log not in self.test_log:
            self.test_log.add(log)
            with open('log_ident.txt', 'a') as f:
                f.write(f'{log}\n')

    def ensure_match_pk(self, match_ident, start_time, is_live, status, game_id='debug'):
        # По истории game_id еще можно попробовать чекнуть
        # Новый идентификатор
        if match_ident not in self.match_identifiers:
            match_pk = self.__set_new_match_pk(match_ident, start_time, is_live, status, game_id)
            return match_pk

        # Определил матч с минимальной разницей во времени
        closets_dict = min(self.match_identifiers[match_ident], key=lambda t: abs(t['start_time'] - start_time))
        current_log_data = f"{match_ident=}; {start_time=}; {is_live=}; {status=}; {game_id=}; {closets_dict=}"
        past_status = closets_dict['status']
        past_live = closets_dict['is_live']
        closets_start_time = closets_dict['start_time']

        # Хороший случай, когда время начала и лайв равны. Однозначно тот же самый матч
        if start_time == closets_start_time and is_live == past_live:
            self.add_log_ident(f"{current_log_data} {closets_dict['match_pk']=} IDEAL")
            return closets_dict['match_pk']

        # Из линии в лайв
        if not past_live and is_live:
            self.add_log_ident(f"{current_log_data} {closets_dict['match_pk']=} GO_TO_LIVE")
            return closets_dict['match_pk']

        # После лайва пришла линия
        if past_live and not is_live:
            # Не было первого тайма и тп, т.е. до начала матча вся движуха
            if past_status == '':
                self.add_log_ident(f"{current_log_data} {closets_dict['match_pk']=} MOVES_BEFORE_START")
                return closets_dict['match_pk']

            # Уже матч поиграл какой-то период, и тут линия. Странно... Наверное, новый матч, но позже
            else:
                if abs(start_time - closets_start_time) >= 6 * 3600:
                    match_pk = self.__set_new_match_pk(match_ident, start_time, is_live, status, game_id)
                    self.add_log_ident(f"{current_log_data} {match_pk=} NEW_MATCH_FOR_LINE")
                    return match_pk
                else:
                    # Хз че такое, почему после первого тайма появился матч по линии...
                    self.add_log_ident(f"{current_log_data} {closets_dict['match_pk']=} LINE_IN_THE_MIDDLE_OF_LIVE")
                    return closets_dict['match_pk']

        # Когда из лайва в лайв или из линии в линию время начала меняется не сильно
        if abs(start_time - closets_start_time) <= 6 * 3600:
            self.add_log_ident(f"{current_log_data} {closets_dict['match_pk']=} UNREAL_BUT_LOW_CHANGE_START_TIME")
            return closets_dict['match_pk']

        # Когда по линии два матча, например, для этих команд в разное время
        match_pk = self.__set_new_match_pk(match_ident, start_time, is_live, status, game_id)
        self.add_log_ident(f"{current_log_data} {match_pk=} WHAT?")
        return match_pk

    async def coming_soon_finished(self, match_pk):
        await asyncio.sleep(3600 * 3)
        if match_pk not in self.finished_matches:
            self.finished_matches.add(match_pk)
            await self.add_to_archive(match_pk)

    def process_indicators(self, cell_id, new_odd, is_favourite, db_odd, time_now):
        is_change = False

        if is_favourite != self.indicators[cell_id]['is_favourite']:
            self.indicators[cell_id]['is_favourite'] = is_favourite
            is_change = True

        # Для обычных кэфов
        if new_odd < 0 and abs(new_odd) != abs(db_odd):
            self.indicators[cell_id]['is_block'] = True
            self.indicators[cell_id]['blocks_count'] += 1
            is_change = True

        # Только для обычных кэфов делаем их по модулю
        new_odd = abs(new_odd) if cell_id > 0 else new_odd
        db_odd = abs(db_odd) if cell_id > 0 else db_odd

        # Резкое движение отсеиваем прям тут
        if db_odd and new_odd:
            if cell_id > 0 and 1 - new_odd / db_odd > 0.2 and 1 / new_odd - 1 / db_odd > 0.13:
                # Начинаем отсчет с текущего кэфа
                self.indicators[cell_id]['max_value'] = new_odd
                self.indicators[cell_id]['min_value'] = new_odd
                self.indicators[cell_id]['min_value_time'] = time_now
                self.indicators[cell_id]['max_value_time'] = time_now
                self.indicators[cell_id]['drops_count'] = 0
                self.indicators[cell_id]['open_time'] = time_now
                is_change = True

            # Тотал или фора тоже резко двинулась
            # if cell_id < 0 and db_odd - new_odd <= 0.75:
            #     pass

        # Когда кэф пропадал после значимого ивента
        if self.indicators[cell_id]['max_value'] is self.indicators[cell_id]['min_value'] is None:
            self.indicators[cell_id]['max_value'] = new_odd
            self.indicators[cell_id]['min_value'] = new_odd
            self.indicators[cell_id]['min_value_time'] = time_now
            self.indicators[cell_id]['max_value_time'] = time_now
            is_change = True

        if new_odd > self.indicators[cell_id]['max_value']:
            # Забываем все нафиг, если кэф стал больше максимального. Иначе он потом не упадет
            self.indicators[cell_id]['max_value'] = new_odd
            self.indicators[cell_id]['min_value'] = new_odd
            self.indicators[cell_id]['min_value_time'] = time_now
            self.indicators[cell_id]['max_value_time'] = time_now
            self.indicators[cell_id]['drops_count'] = 0
            self.indicators[cell_id]['open_time'] = time_now
            is_change = True

        # Засчитываем падение только когда меньше минимального
        if new_odd < self.indicators[cell_id]['min_value']:
            self.indicators[cell_id]['min_value'] = new_odd
            self.indicators[cell_id]['min_value_time'] = time_now
            self.indicators[cell_id]['drops_count'] += 1
            is_change = True

        return is_change

    def process_odds(self, match, insert_tasks):
        pk_game_id = match['pk_game_id']
        time_now = match['time_now']
        current_score = self.events[pk_game_id]['score']

        odds = match['odds']

        for cell_ident, new_odd in odds.items():
            # Ну а че еще проверять
            if new_odd is None:
                continue

            market_name, cell_name = cell_ident.split('+')
            is_favourite = self.get_is_favourite(current_score, market_name, cell_name)

            # Создаем клеточку
            if cell_ident not in self.cells[pk_game_id]:
                self.cells[pk_game_id][cell_ident] = self.get_next_cell_id() if not cell_ident.endswith(
                    'Value') else -self.get_next_cell_id()
                cell_id = self.cells[pk_game_id][cell_ident]
                _add_indicators = {'max_value': new_odd, 'min_value': new_odd,  # модули ниже накинем
                                   'is_favourite': is_favourite,
                                   'min_value_time': time_now, 'max_value_time': time_now,
                                   'open_time': time_now, 'last_upd_time': time_now,
                                   'is_empty': False
                                   }

                if cell_id > 0:
                    _add_indicators |= {'blocks_count': int(bool(new_odd < 0)), 'is_block': new_odd < 0,
                                        'max_value': abs(new_odd), 'min_value': abs(new_odd)
                                        # Модуль тут накидываем для обычных кэфов
                                        }

                self.indicators[cell_id] = BASE_INDICATORS | _add_indicators
                insert_tasks['cells'].append([cell_id, market_name, cell_name, pk_game_id])

                # Сразу и коэффициент добавляем в базу
                self.odds[cell_id] = new_odd
                insert_tasks['odds'].add(cell_id)

            cell_id = self.cells[pk_game_id][cell_ident]
            db_odd = self.odds[cell_id]

            #  Для старых матчей способ их обновления. Можно убрать позже
            if cell_id not in self.indicators:
                _add_indicators = {'max_value': new_odd, 'min_value': new_odd,
                                   'is_favourite': is_favourite,
                                   'max_value_time': time_now, 'min_value_time': time_now,
                                   'open_time': time_now, 'last_upd_time': time_now,
                                   }

                if cell_id > 0:
                    _add_indicators |= {'blocks_count': int(bool(new_odd < 0)),
                                        'max_value': abs(new_odd), 'min_value': abs(new_odd)}

                self.indicators[cell_id] = BASE_INDICATORS | _add_indicators

            # Чтобы учесть случай, когда на один матч несколько ссылок за один проход
            cell_is_processed_yet = cell_id in insert_tasks['processed_cells']

            if cell_is_processed_yet:
                return False  # Has bug

            insert_tasks['processed_cells'].add(cell_id)
            self.indicators[cell_id]['is_empty'] = False

            if cell_id > 0:
                has_changed = self.process_indicators(cell_id, new_odd, is_favourite, db_odd, time_now)
                if has_changed:
                    insert_tasks['update_indicators'].add(cell_id)

            if db_odd != new_odd:
                insert_tasks['odds'].add(cell_id)
                self.indicators[cell_id]['last_upd_time'] = time_now  # Только если кэф изменился
                insert_tasks['update_indicators'].add(cell_id)

                if cell_is_processed_yet:
                    # Две ссылки на один матч одновременно. Пофиксю скоро возможно
                    if new_odd and self.odds.get(cell_id):
                        self.odds[cell_id] = new_odd if abs(new_odd) > abs(db_odd) else db_odd
                else:
                    # Обязательно вносим как есть!
                    self.odds[cell_id] = new_odd

        main_total = odds.get('Total+Value', None)
        main_handicap = odds.get('Handicap+Value', None)

        favourite = '3'

        odds_1x2 = [[i, odds[i]] for i in odds if i.startswith('1x2')]
        if odds_1x2:
            favourite_name = min(odds_1x2, key=lambda x: x[-1])[0]
            if 'p1' in favourite_name:
                favourite = '0'
            elif 'draw' in favourite_name:
                favourite = '1'
            else:
                favourite = '2'
        else:
            if main_handicap:
                if main_handicap < 0:
                    favourite = '0'
                else:
                    favourite = '2'

        return main_total, main_handicap, favourite

    def process_match(self, match, insert_tasks):
        game_type = match['game_type']
        is_live = match['is_live']
        game_id = match['game_id']
        league_id = match['league_id']
        team1_id = match['team1_id']
        team2_id = match['team2_id']
        start_time = match['start_time']
        match_name = match['match_name']
        events = match['events']
        status = match.get('status')
        time_now = match['time_now']
        live_time = match['live_time']
        live_time = min(live_time, 32767)  # Чтобы бага не было

        match_ident = f"{team1_id}+{team2_id}"

        match_pk = self.ensure_match_pk(match_ident=match_ident, start_time=start_time, is_live=is_live,
                                        status=status, game_id=game_id)

        if match_pk not in self.matches:
            self.matches[match_pk] = {'start_time': start_time, 'is_live': is_live, 'status': status,
                                      'league_id': league_id}
            insert_tasks['matches'].append(
                [match_pk, match_name, league_id, team1_id, team2_id, start_time, status])

        # Матч в лайве, но данные пришли с линии — пропускаем
        # TODO: разобраться с кейсом "матч снова попал в лайв через день"
        if self.matches[match_pk]['is_live'] and not is_live:
            return

        # Прошедшем проверки матче обновляем данные идентификатора
        for ident_data in self.match_identifiers[match_ident]:
            if ident_data['match_pk'] == match_pk:
                ident_data['status'] = status
                ident_data['is_live'] = is_live
                ident_data['start_time'] = start_time

        # Матч был по линии и появился в лайве. Теперь он всегда только по лайву
        if not self.matches[match_pk]['is_live'] and is_live:
            self.matches[match_pk]['is_live'] = is_live

        if game_type == 'main':
            if self.matches[match_pk]['start_time'] != start_time:
                change = abs(self.matches[match_pk]['start_time'] - start_time)
                print(f"Для {match_pk=} start_time изменилось на {change}")
                self.matches[match_pk]['start_time'] = start_time
                asyncio.create_task(
                    self.exec_command(f'UPDATE matches SET start_time = {start_time} WHERE match_pk = {match_pk}')
                )
            if self.matches[match_pk]['league_id'] != league_id:
                self.matches[match_pk]['league_id'] = league_id
                print(f"Для {match_pk=} лига изменилась с {self.matches[match_pk]['league_id']} на {league_id}")
                asyncio.create_task(
                    self.exec_command(f'UPDATE matches SET league_id = {league_id} WHERE match_pk = {match_pk}')
                )

        if match_pk not in self.match_games:
            self.match_games[match_pk] = {}

        if game_type not in self.match_games[match_pk]:
            pk_game_id = self.get_next_pk_game_id()

            __current_score = events.get('score', '0:0')
            score_upd_time = 0 if __current_score == '0:0' else time_now

            self.match_games[match_pk][game_type] = {'pk_game_id': pk_game_id, 'game_id_history': {game_id},
                                                     'status': status,
                                                     'score': __current_score,
                                                     'score_upd_time': score_upd_time,
                                                     'main_total': None,
                                                     'main_handicap': None,  # Ниже изменятся
                                                     'favourite': 3  # Чтобы изменился точно
                                                     }

            insert_tasks['match_games'].append(
                # None, None, '3' это main_total, main_handicap и favourite. Они изменятся позже
                [pk_game_id, match_pk, game_type, f"{ {game_id} }", __current_score, score_upd_time, None, None, '3'])

        pk_game_id = self.match_games[match_pk][game_type]['pk_game_id']
        match['pk_game_id'] = pk_game_id

        past_status = self.matches[match_pk]['status']

        self.match_games[match_pk]['status'] = status  # Обновили статус в базе
        if past_status != status:
            self.matches[match_pk]['status'] = status
            insert_tasks['events'].append([pk_game_id, 'status', status, time_now])
            asyncio.create_task(
                self.exec_command(f'UPDATE matches SET status = $1 WHERE match_pk = {match_pk}', status))

            # Добавляем в список на удаление.
            if status == "2nd half" and match_pk not in self.coming_soon_waiting_finished:
                self.coming_soon_waiting_finished.add(match_pk)
                asyncio.create_task(self.coming_soon_finished(match_pk))

        # Обновляем на актуальный game_id для сигналов, сайта и тп
        if game_id not in self.match_games[match_pk][game_type]['game_id_history']:
            self.match_games[match_pk][game_type]['game_id_history'].add(game_id)
            asyncio.create_task(
                # ADD TO ACTUAL GAME ID
                self.exec_command(f'UPDATE match_games SET game_id_history=game_id_history||{game_id} '
                                  f'WHERE pk_game_id={pk_game_id} and NOT({game_id} = ANY(game_id_history));')
            )

        if pk_game_id not in self.cells:
            self.cells[pk_game_id] = {}

        # Во все клеточки добавляем все клеточки с pk_game_id
        for _cell_id in self.cells[pk_game_id].values():
            insert_tasks['all_cells'].add(_cell_id)

        # Первый раз заносим все ивенты
        if pk_game_id not in self.events:
            self.events[pk_game_id] = events
            # Статус тоже заносим
            insert_tasks['events'].append([pk_game_id, 'status', status, time_now])
            for event_name, event_value in self.events[pk_game_id].items():
                insert_tasks['events'].append([pk_game_id, event_name, event_value, time_now])

        for event_name, event_value in events.items():
            # Опять же просто баг на хбете, отчего пропадают данные о ивентах
            # if event_value == '0:0':
            #     continue

            if self.events[pk_game_id].get(event_name) != event_value:
                self.events[pk_game_id][event_name] = event_value
                insert_tasks['events'].append([pk_game_id, event_name, event_value, time_now])

                # Произошел значимый ивент!
                if event_name in ['score', 'red_cards', 'penalties']:

                    # Обнуляем все индикаторы
                    cell_ids = self.cells.get(pk_game_id, {}).values()
                    for cell_id in cell_ids:
                        if cell_id in self.indicators:
                            _upd_indicators = {'min_value': None, 'max_value': None, 'drops_count': 0,
                                               'min_value_time': time_now, 'max_value_time': time_now}

                            # Обновляем время последнего гола
                            if event_name == 'score':
                                asyncio.create_task(self.exec_command(
                                    f'UPDATE match_games SET score = $1, score_upd_time = $2 WHERE pk_game_id = {pk_game_id}',
                                    self.events[pk_game_id]['score'], time_now))
                                # Даем право на отправку повторных сигналов после изменения счета
                                # _upd_indicators |= {'score_upd_time': time_now,
                                #                     'current_score': self.events[pk_game_id]['score']}

                            # Обновляем индикаторы
                            self.indicators[cell_id] |= _upd_indicators

        if live_time != self.events[pk_game_id].get('live_time', 0):
            self.events[pk_game_id]['live_time'] = live_time
            insert_tasks['live_time'][pk_game_id] = live_time, time_now  # Добавили в очередь на вставку

        self.events[pk_game_id]['start_time'] = start_time

        result = self.process_odds(match, insert_tasks)
        if result:
            main_total, main_handicap, favourite = result

            # Меняем "главный" тотал и фору в match_games + фаворита матча
            if (self.match_games[match_pk][game_type]['main_total'] != main_total) or \
                (self.match_games[match_pk][game_type]['main_handicap'] != main_handicap) or \
                (self.match_games[match_pk][game_type]['favourite'] != favourite):

                self.match_games[match_pk][game_type]['main_total'] = main_total
                self.match_games[match_pk][game_type]['main_handicap'] = main_handicap
                self.match_games[match_pk][game_type]['favourite'] = favourite

                # Если только что был добавлен (типо оптимизация)
                if insert_tasks['match_games'] and insert_tasks['match_games'][-1][0] == pk_game_id:
                    insert_tasks['match_games'][-1][6] = main_total
                    insert_tasks['match_games'][-1][7] = main_handicap
                    insert_tasks['match_games'][-1][8] = favourite
                else:
                    asyncio.create_task(self.exec_command(
                        f'UPDATE match_games SET main_total = {main_total}, main_handicap = {main_handicap}, favourite={favourite} WHERE pk_game_id = {pk_game_id}'.replace(
                            'None', 'null')))

        added_time = match.get('added_time')
        if added_time:
            added_time_info = self.match_games[match_pk][game_type].get('added_time_info')
            if added_time_info:
                last_date_added_time = added_time_info['last_date_added_time']
                last_added_time = added_time_info['value']
                if last_date_added_time - time_now >= 5 * 60 and added_time != last_added_time:
                    # Обновили данные
                    self.match_games[match_pk][game_type]['added_time_info'] = {'status': status,
                                                                                'last_date_added_time': time_now,
                                                                                'value': added_time}
                    insert_tasks['events'].append([pk_game_id, 'added_time', added_time, time_now])
            else:
                insert_tasks['events'].append([pk_game_id, 'added_time', added_time, time_now])

                self.match_games[match_pk][game_type]['added_time_info'] = {'status': status,
                                                                            'last_date_added_time': time_now,
                                                                            'value': added_time}

        if get_time_now() >= start_time and pk_game_id not in self.init_odds:
            self.init_odds[pk_game_id] = {}
            for cell_ident, cell_id in self.cells.get(pk_game_id, {}).items():
                if cell_ident in ['1x2+p1', '1x2+draw', '1x2+p2']:
                    runner_name = cell_ident.split('+')[-1]
                    self.init_odds[pk_game_id][f'init_{runner_name}'] = self.odds.get(cell_id)

            self.init_odds[pk_game_id][f'init_total'] = self.odds.get(
                self.cells.get(pk_game_id, {}).get('Total+Value', 0))
            self.init_odds[pk_game_id][f'init_handicap'] = self.odds.get(
                self.cells.get(pk_game_id, {}).get('Handicap+Value', 0))
            init_odds = self.init_odds[pk_game_id]
            asyncio.create_task(
                self.exec_command(
                    'INSERT INTO initial_odds (pk_game_id, init_p1, init_draw, init_p2, init_total, init_handicap) VALUES ($1, $2, $3, $4, $5, $6)',
                    pk_game_id, init_odds.get('init_p1'), init_odds.get('init_draw'), init_odds.get('init_p2'),
                    init_odds.get('init_total'), init_odds.get('init_handicap'))
            )

    async def add_data(self, all_matches_list, live_status, time_now):
        # [cells, events, odds] чтобы после cells была небольшая задержка. Иначе fk_key может не увидеть в cells
        insert_queue = ['matches', 'match_games', 'cells', 'events']  # Порядок вставки

        indicators_queue = ['min_value', 'max_value', 'min_value_time', 'max_value_time',
                            'drops_count', 'blocks_count', 'is_favourite',
                            'open_time', 'last_upd_time', 'is_block', 'is_empty']

        insert_tasks = {'matches': [], 'events': [], 'match_games': [], 'cells': [],
                        # Сюда часть переменных перенесли
                        'odds': set(), 'all_cells': set(), 'processed_cells': set(), 'update_indicators': set(),
                        'live_time': {}}

        live_status = '---LINE---' if not live_status else 'LIVE!!'

        # Сортировка от main и далее (т.к. != 'main' выдаст 0, в остальных случаях 1 => main будет первым)
        all_matches_list.sort(key=lambda x: 0 if x.get('game_type') == 'main' else 1)

        for match in all_matches_list:
            if not match:
                continue

            has_bug = self.process_match(match, insert_tasks)
            if has_bug:
                with open('urrrraaaaaaaaaa.txt', 'w', encoding='utf8') as f:
                    f.write(str(all_matches_list) + '\n' + str(has_bug))

        # Без вести пропавшие матчи клеточки
        missing_cells = insert_tasks['all_cells'] - insert_tasks['processed_cells']
        for missing_cell_id in missing_cells:
            null_odd = 0 if missing_cell_id > 0 else None
            if self.odds[missing_cell_id] != null_odd:
                self.odds[missing_cell_id] = null_odd
                insert_tasks['odds'].add(missing_cell_id)

                # Добавляем индикатор о том, что ячейка пустая
                if missing_cell_id in self.indicators:
                    self.indicators[missing_cell_id]['is_empty'] = True
                    insert_tasks['update_indicators'].add(missing_cell_id)

        # Непосредственно вставка в базу
        for table_name in insert_queue:
            list_values = insert_tasks[table_name]
            if not list_values:
                continue

            sql_values = [tuple(i) for i in list_values]
            await self.exec_command(f'INSERT INTO {table_name} VALUES {str(sql_values)[1:-1]}'.replace('None', 'null'))
            print(f'[{live_status}] INSERT {len(sql_values)} values {table_name}')

            # Индикаторы обновляем вместе с ячейками
            if table_name == 'cells':
                cell_ids = [i[0] for i in list_values]
                str_values = ''
                for cell_id in cell_ids:
                    if str_values.endswith(')'):
                        str_values += ','

                    values = [self.indicators[cell_id][
                                  indicator_name] if indicator_name != 'current_score' else f"'{self.indicators[cell_id][indicator_name]}'"
                              for indicator_name in indicators_queue]
                    str_values += f"({cell_id}, {','.join(map(str, values))})"
                await self.exec_command(
                    f"""INSERT INTO indicators (cell_id, {','.join(indicators_queue)}) VALUES {str_values}""".replace(
                        'None', 'null').replace('[', 'array['))

        if insert_tasks['odds']:
            await self.exec_command(
                f'INSERT INTO odds VALUES {str([(cell_id, self.odds[cell_id], time_now) for cell_id in insert_tasks["odds"]])[1:-1]}'
                f' ON CONFLICT (cell_id, time) DO UPDATE SET odd = EXCLUDED.odd'.replace(
                    'None', 'null'))
            print(f'[{live_status}] INSERT {len(insert_tasks["odds"])} ODDS')

        if insert_tasks['live_time']:
            await self.exec_command(
                f"INSERT INTO live_time VALUES {str([(k, *v) for k, v in insert_tasks['live_time'].items()])[1:-1]}")

        if insert_tasks['update_indicators']:
            print(f"update_indicators={len(insert_tasks['update_indicators'])}")
            insert_tasks['update_indicators'] = [
                (cell_id,) + tuple([self.indicators[cell_id][key] for key in indicators_queue]) for cell_id in
                insert_tasks['update_indicators']]
            query = f'''
INSERT INTO indicators (
    cell_id, {','.join(indicators_queue)}
)
VALUES
    {str(insert_tasks['update_indicators'])[1:-1].replace('None', 'NULL')}
ON CONFLICT (cell_id) DO UPDATE
SET
    -- min_value = EXCLUDED.min_value # ПРИМЕР строки
    {','.join(f"{i}=EXCLUDED.{i}" for i in indicators_queue)}
            '''.replace('[', 'array[')

            await self.exec_command(query)


class Parser:
    def __init__(self, db: DB, is_live, sport=1):

        self.db = db

        self.sport = sport
        self.is_live = is_live
        self.feed = 'LiveFeed' if self.is_live else 'LineFeed'

        self.semaphore = asyncio.Semaphore(25 if self.is_live else 20)

        # TODO: на сервере использовать 1xbet.com напрямую
        self.domain = 'https://1xbet.com' if not self.is_live else 'https://ca.1x001.com/service-api'
        self.headers = base_headers
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3 if self.is_live else 5),
                                             connector=aiohttp.TCPConnector(limit=200))

        self.allow_periods = ['main', '1st half']  # main автоматом включен
        self.allow_events = {1: 'score', 26: 'yellow_cards', 70: 'corners', 71: 'red_cards', 72: 'penalties'}
        self.BASE_EVENTS = {v: '0:0' for v in self.allow_events.values()}

        self.allow_odds = {1: {'name': '1x2', 1: 'p1', 2: 'draw', 3: 'p2'},
                           2: {'name': 'Handicap', 7: "1 {}", 8: '2 {}'},
                           # 8: {'name': 'Double chance', 4: '1x', 5: '12', 6: '2x'},
                           15: {'name': 'Team total 1', 11: 'Over {}', 12: 'Under {}'},  # Еще азиатские
                           62: {'name': 'Team total 2', 13: 'Over {}', 14: 'Under {}'},
                           17: {'name': 'Total', 9: "Over", 10: "Under"},
                           99: {'name': 'Total', 3829: "Over", 3830: "Under", 3827: 'Over', 3828: 'Under'},
                           # Asian
                           19: {'name': 'Both to score', 180: "Yes", 181: 'No'},
                           2854: {'name': 'Handicap', 3829: "1 {}", 3830: '2 {}'},
                           }

        self.last_check_alive_time = {}  # domain -> time

        self.time_now = get_time_now()

    async def find_new_domain(self):
        try:
            # https://refpa3219i049.top/L?tag=d_1557259m_1599c_&site=1557259&ad=1599
            new_domain = await self.session.get('https://llive.tech/k0bKmO')
        except Exception as e:
            # Ну хз, что еще делать если все домены не работают
            while 1:
                try:
                    await self.session.post(
                        f"https://api.telegram.org/bot{os.getenv('TELEGRAM_TOKEN')}/sendMessage",
                        json={"chat_id": int(os.getenv("TELEGRAM_CHAT_ID")), "text": f'Xbet Error with update domain: {e=}'})
                    break
                except Exception as e_send:
                    print('Не удалось отправить в тг', e_send)
                    await asyncio.sleep(3)

            await asyncio.sleep(300)  # Каждые 5 минут пробуем заново обновить токен
            return await self.update_domain()

        self.domain = self.get_clear_domain(str(new_domain.url)) + '/service-api'

        print(f'[Success] Домен {self.domain} работает успешно!')

    async def update_domain(self):
        # Сначала из доступных доменов чекаем
        for dom in [self.domain, 'https://ca.1x001.com/service-api', 'https://1xlite-0032263.bar/service-api']:
            check = await self.check_alive(dom)
            if check:
                self.domain = dom
                return True

        print(f'[Warning] Домен {self.domain} не работает. Попытка обновить его')
        await asyncio.sleep(random.random())

        # Если имеющиеся домены не работают чекаем новый
        return await self.find_new_domain()

    @staticmethod
    def get_clear_domain(domain):
        return f"{urlparse(domain).scheme}://{urlparse(domain).netloc}"

    async def check_alive(self, domain=None):
        if domain is None:
            domain = self.domain

        clear_domain = self.get_clear_domain(domain)

        # Минимум минута с прошлого обновления
        if time.time() - self.last_check_alive_time.get(clear_domain, 0) < 60:
            print('Обновление не выполнено, прошло меньше минуты')
            return False

        self.last_check_alive_time[clear_domain] = time.time()
        try:
            resp = await self.session.get(clear_domain)
            if resp.status < 400:
                print(f'[Success] Домен {domain} работает. Статус: {resp.status}')
                return True

            print(f'[Success] Домен {domain} НЕ работает. Статус: {resp.status}')
            return False

        except Exception as e:
            print(f'[Error] Домен {domain} не работает: {e}')
            return False

    async def _api_request(self, url, attempts=5):
        while attempts > 0:
            attempts -= 1
            async with self.semaphore:
                try:
                    async with self.session.get(url, headers=self.headers, proxy=None) as response:
                        content_type = response.content_type

                        if 'json' not in content_type:
                            if self.is_live:
                                await asyncio.sleep(2)
                                continue

                            print('Какая-то фигня', content_type, f"{url=}")
                            await self.update_domain()
                            await asyncio.sleep(random.random())
                            return await self._api_request(url, attempts)

                        return await response.json()  # Точно будет json из-за проверки выше

                except asyncio.TimeoutError:
                    print('TimeoutErr', url)
                    await asyncio.sleep(5)
                    continue

                except aiohttp.ServerDisconnectedError:
                    await asyncio.sleep(0.3 + 1.2 / attempts)

                except Exception as e:
                    print(f'sleep {0.3 + attempts / 10} {e=} {url=}')
                    await asyncio.sleep(0.3 + attempts / 10)

                await asyncio.sleep(random.random())

        if attempts == 0:
            print('MAKE REQ ERROR', url)
            await asyncio.sleep(1)
            return await self._api_request(url, -1)

        if attempts == -1:
            return {}

    async def fetch_leagues_ids(self):
        data = await self._api_request(
            f'{self.domain}/{self.feed}/GetChampsZip?sport={self.sport}'
            '&lng=en'
            '&country=1'
            '&virtualSports=true'
            '&groupChamps=true'
        )
        return self._parse_leagues_ids(data)

    def _parse_leagues_ids(self, data):
        if not data.get('Value'):
            print('Нет данных для лиги', data)
            return {}

        leagues_values = []
        all_leagues = []
        league_ids = []
        for champ in data['Value']:
            if champ.get('SC'):
                for league in champ['SC']:
                    league['Country'] = champ.get('L')
                    all_leagues.append(league)
            else:
                all_leagues.append(champ)

        for league_data in all_leagues:
            league_id = league_data.get('LI', 0)

            if league_id in stop_leagues.keys():
                continue

            league_ids.append(league_id)
            league = league_data.get("L", '').replace("'", '`')
            country = league_data.get('Country')

            if not country and '.' in league:
                country = league.split('.')[0]

            country = country or '-'
            leagues_values.append((league_id, league, country))

        if leagues_values:
            asyncio.create_task(
                self.db.exec_command(f'INSERT INTO leagues VALUES {str(leagues_values)[1:-1]} ON CONFLICT DO NOTHING'))
        return league_ids

    @staticmethod
    def filter_match(match: dict):
        if match.get("DI") or match.get('AVZ'):
            # Матчи с множеством команд одновременно (Альтернативные) либо некоторые короткие матчи
            return False

        team1_id = match.get('O1I')
        team2_id = match.get('O2I')

        if not (team1_id and team2_id):
            # Ну нафиг такой матч
            return False

        return True

    async def fetch_match_ids_by_league(self, league_id):
        data = await self._api_request(
            f'{self.domain}/{self.feed}/GetChampZip?sport={self.sport}'
            f'&champ={league_id}'
            '&lng=en'
            '&country=1'
        )

        match_ids = self._parse_league(data)
        return match_ids

    def _parse_league(self, data):
        """Первичный анализ матчей (отброс явно не нужных)"""
        if not data.get('Value'):
            print('Нет данных в лиге', data)
            return []

        match_ids = set()
        for match in data['Value'].get('G', []):
            if not self.filter_match(match):
                continue

            match_id = min(match.get('CI', float('inf')), match.get('I', float('inf')))  # Для линии только I
            match_ids.add(match_id)  # Добавляем именно этот айди, потому что на старом может не быть данных

            for period_data in match.get("SG", []) or match.get("BIG", []):
                period_name = f"{period_data.get('PN', '')} {period_data.get('TG', '')}".strip().lower()
                # Периоды тоже добавляем в общую кучу
                if period_name in self.allow_periods:
                    period_id = min(period_data.get('I', float('inf')), period_data.get('CI', float('inf')))
                    match_ids.add(period_id)

        return list(match_ids)

    async def get_match_odds(self, match_id):
        data = await self._api_request(
            f'{self.domain}/{self.feed}/GetGameZip?id={match_id}'
            "&lng=en"
            "&isSubGames=true"
            "&GroupEvents=true"
            "&countevents=1600"
            "&grMode=4"
            "&country=1"
            "&marketType=1"
        )
        return self._parse_match_data(data)

    def parse_match_odds(self, match):
        result = {}
        raw_new_trends = {'Total': {}, "Handicap": {}}
        for markets in match.get('GE', []):
            markets_data = markets.get('E', [])
            for market in markets_data:
                for odd in market:
                    global_odd_id = odd.get('G')
                    local_odd_id = odd.get('T')

                    if not self.allow_odds.get(global_odd_id) or not self.allow_odds[global_odd_id].get(
                        local_odd_id):  # При добавлении нового сюда!!!
                        continue

                    value = odd.get('P', 0)
                    is_blocked = odd.get('B', False)
                    new_odd = -odd['C'] if is_blocked else odd['C']

                    market_name = self.allow_odds[global_odd_id]['name']
                    cell_name = self.allow_odds[global_odd_id].get(local_odd_id, '')
                    if value is not None and '{}' in cell_name:
                        value = f"{value:g}"  # :g убирает незначащий ноль
                        cell_name = cell_name.format(value)
                    elif value:
                        value = f"{value:g}"  # :g убирает незначащий ноль
                        cell_name = f"{cell_name} {value}"

                    new_odd = float(new_odd)

                    # В без game_type, т. к. для этого pk_game_id есть однозначный game_type
                    cell_ident = f"{market_name}+{cell_name}"
                    result[cell_ident] = new_odd

                    if market_name in raw_new_trends:  # Если имя добавлено в изначальные ключи
                        side = cell_name.split()[0]
                        value = float(cell_name.split()[-1])
                        left_value = value if market_name != "Handicap" else (value if side == '1' else -value)
                        if left_value not in raw_new_trends[market_name]:
                            raw_new_trends[market_name][left_value] = []
                        raw_new_trends[market_name][left_value].append(new_odd)

        # Трендики main total value
        new_trends = {key: min(subdict,
                               key=lambda x: abs(subdict[x][0] - subdict[x][1]) if len(subdict[x]) == 2 else float(
                                   'inf'))
                      for key, subdict in raw_new_trends.items() if subdict}
        for market_name, new_value in new_trends.items():
            cell_ident = f"{market_name}+Value"
            result[cell_ident] = new_value
        return result

    def convert_match_data(self, match: dict):
        """Возвращает данные матча в ПОНЯТНОМ ЧИСТОМ ВИДЕ."""
        team1_id, team2_id = match.get('O1I'), match.get('O2I')

        if not (match and team1_id and team2_id):
            return {}

        league_id = match.get("LI")
        start_time = match.get('S', 0)

        not_normal_match = match.get('V') or match.get("VE")
        if not_normal_match:
            # print(not_normal_match)  # ["Penalty Shootout", "Extra-Time"] пока не знаю как обрабатывать серию пенальти
            return {}

        game_id = min(match.get("I", float('inf')), match.get("CI", float('inf')))
        game_type = 'main' if not (match.get('PN') or match.get('TG')) else (match.get('PN') or match.get('TG'))
        if game_type not in self.allow_periods:
            # Да, бывает лагануло
            return {}

        result = {'events': self.BASE_EVENTS.copy(),
                  'match_name': f"{match.get('O1') or match.get('O1E', '')} vs {match.get('O2') or match.get('O2E', '')}".replace(
                      "'", '`'),
                  'team1_id': team1_id, 'team2_id': team2_id,
                  'league_id': league_id, 'start_time': start_time,
                  'game_id': game_id,
                  'game_type': game_type,
                  'live_time': 0,  # Изменится если матч в лайве
                  'stat_id': match.get('STI'),
                  'is_live': self.is_live}

        # Доп игры матча
        for period_data in match.get("SG", []) or match.get("BIG", []):
            period_name = f"{period_data.get('PN', '')} {period_data.get('TG', '')}".strip().lower()

            period_id = min(period_data.get('I', float('inf')), period_data.get('CI', float('inf')))
            # Сначала проверяем тип игры, потом уже фильтруем
            if period_id == game_id:
                result['game_type'] = period_name
                # В общем разделе одно, а на матче другое. Приоритет на матч конечно же
                if period_name not in self.allow_periods:
                    return {}

            # Фильтр по периодам
            if period_name not in self.allow_periods:
                continue

        # Ивенты и данные о матче
        if 'SC' in match:
            stat_data = match['SC']
            time_seconds = stat_data.get('TS', 0)
            result['live_time'] = time_seconds

            info = stat_data.get(
                'I')  # 'Penalties 0-1', 'Pre-match betting', '', 'Penalty Shot by Melbourne University (Women)'
            if info not in _statuses:
                _statuses.append(info)
                with open('statuses.txt', 'a', encoding='utf8') as f:
                    f.write(info + '\n')

            status = stat_data.get('CPS')  # тайм/перерыв
            result['status'] = status
            if status == 'Game finished':
                # TODO: подтянуть хронологию событий GetChronoOfPlay
                return result

            if stat_data.get("S"):  # Добавочное время и еще чето
                # TODO : добавить это
                result['added_time'] = stat_data["S"][0] and stat_data['S'][0].get('Value')
                # Has 'Key' and "Value" {"S": [{"Key": "AddTime","Value": "+6"}]}

            # Обрабатываем ивенты
            events_data = stat_data.get('ST', [{}])[0].get('Value', [])
            events_data.append(stat_data['FS'] | {'ID': 1})  # + счет добавили как ивент

            for event_data in events_data:
                event_id = event_data['ID']

                if event_id not in self.allow_events:
                    continue

                event_name = self.allow_events[event_id]

                try:
                    s1, s2 = int(event_data.get('S1') or 0), int(event_data.get('S2') or 0)
                except ValueError:
                    s1, s2 = float(event_data.get('S1') or 0), float(event_data.get('S2') or 0)

                event_str = f"{s1}:{s2}"

                result['events'][event_name] = event_str
        else:
            result['status'] = 'line'

        return result

    def _parse_match_data(self, match):
        match = match.get("Value")
        if not match or not self.filter_match(match):
            return {}

        match_data = self.convert_match_data(match)
        if not match_data:
            return {}

        match['game_type'] = match_data['game_type']
        match_data['time_now'] = self.time_now
        match_data['odds'] = self.parse_match_odds(match)
        return match_data

    async def run_parsing(self):
        await self.update_domain()
        while 1:
            stat = {}

            live_status = 'LIVE!!!' if self.is_live else '---LINE---'
            stat[live_status] = {}

            self.time_now = get_time_now()  # Обновили текущее время

            total_time = monotonic()

            print(f'[{live_status}] Поехали')
            t_leagues = monotonic()
            league_ids = await self.fetch_leagues_ids()

            all_match_ids = await asyncio.gather(
                *[self.fetch_match_ids_by_league(league_id) for league_id in league_ids])
            all_match_ids = [match_id for sublist in all_match_ids for match_id in sublist]
            stat[live_status]['all_leagues'] = f'{monotonic() - t_leagues:.2f}sec. count:{len(league_ids)}'
            print(f'[{live_status}] Получили лиги')

            t_odds = monotonic()
            all_matches_list = await asyncio.gather(*[self.get_match_odds(match_id) for match_id in all_match_ids])
            print(f'[{live_status}] Получили кэфы')
            stat[live_status]['odds_tasks'] = f'{monotonic() - t_odds:.2f}sec. count: {len(all_match_ids)}'

            t_db = monotonic()
            await self.db.add_data(all_matches_list, live_status=live_status, time_now=self.time_now)
            end_time = monotonic() - total_time

            stat[live_status]['db_time'] = f"{monotonic() - t_db:.2f}sec."
            stat[live_status]['all_time'] = f"{end_time:.2f}sec."

            # self.db.test[self.time_now].clear()
            print(stat)
            if end_time < 4:
                await asyncio.sleep(5)
            else:
                await asyncio.sleep(1)