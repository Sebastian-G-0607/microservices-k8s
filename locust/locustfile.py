import random
from locust import HttpUser, task, between

COUNTRIES_POOL = [
    "GTM", "MEX", "BRA", "ARG", "ESP", "USA", 
    "COL", "CHL", "PER", "FRA", "GER", "ITA"
]

USERNAMES_POOL = [
    "eduardo_G", "carlos_M", "ana_P", "sofia_R", "luis_F",
    "maria_S", "jose_L", "laura_C", "juan_D", "elena_V",
    "pablo_B", "david_H", "lucia_N", "diego_T", "andrea_K"
]

class MatchSimulationUser(HttpUser):
    wait_time = between(0.5, 2.0)

    @task
    def submit_match(self):
        home_team, away_team = random.sample(COUNTRIES_POOL, 2)

        home_goals = random.randint(0, 15)
        away_goals = random.randint(0, 15)

        username = random.choice(USERNAMES_POOL)

        day = random.randint(1, 30)
        hour = random.randint(0, 23)
        minute = random.randint(0, 59)
        second = random.randint(0, 59)
        timestamp = f"2026-06-{day:02d}T{hour:02d}:{minute:02d}:{second:02d}Z"

        payload = {
            "home_team": home_team,
            "away_team": away_team,
            "home_goals": home_goals,
            "away_goals": away_goals,
            "username": username,
            "timestamp": timestamp
        }

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json"
        }

        with self.client.post("/match", json=payload, headers=headers, catch_response=True) as response:
            if response.status_code in [200, 201]:
                response.success()
            else:
                response.failure(f"Error al enviar partido: Status {response.status_code} - {response.text}")
