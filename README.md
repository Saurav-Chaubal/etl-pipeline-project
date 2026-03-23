visualization |
| Docker | Containerized environment |

## Architecture
OpenWeatherMap API → [Airflow DAG] → Python/Pandas → PostgreSQL → Metabase Dashboard

## Setup & Run

1. Clone repo: `git clone https://github.com/YOUR_USERNAME/etl-pipeline-project`
2. Add your API key: Create `.env` with `OPENWEATHER_API_KEY=your_key`
3. Start services: `docker compose up -d`
4. Open Airflow: http://localhost:8080 (airflow / airflow)
5. Open Metabase: http://localhost:3000
6. Enable and trigger `weather_etl_dag` in Airflow

## Dashboard Preview
![Dashboard](screenshots/screenshot1.png)

## Results
- Processes weather data for 5 global cities every hour automatically
- Full retry logic and error handling built in
- Interactive dashboard with bar charts, gauge, and trend lines
