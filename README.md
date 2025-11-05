# Gas Price Data Pipeline

This project implements an automated ETL pipeline using Apache Airflow to collect, process, and store gas price data from an external API.

## Overview

The pipeline fetches hourly gas prices for a specified US state, processes the data, and stores it in a PostgreSQL database for analysis and monitoring.

## Architecture

- **Apache Airflow**: Orchestrates the ETL workflow
- **PostgreSQL**: Stores both Airflow metadata and gas price data
- **Python**: Data processing and API integration
- **Docker**: Containerized deployment

## Pipeline Components

### 1. Data Extraction (`fetch_gas_data`)
- Fetches gas price data from CollectAPI
- Uses Washington state (WA) by default
- Handles API authentication and error checking

### 2. Data Transformation (`process_gas_data`)
- Cleans and structures the raw API response
- Converts price fields to numeric types
- Adds state information to each record
- Removes unnecessary columns

### 3. Data Loading (`save_to_database`)
- Stores processed data in PostgreSQL `fuel_prices` table
- Uses SQLAlchemy for database operations
- Implements error handling and logging

## Setup Instructions

### Prerequisites
- Docker and Docker Compose
- CollectAPI account and API key

### Configuration

1. **Create `.env` file**:
```bash
FUEL_API_KEY=your_api_key_here
DB_HOST=gasdb
DB_PORT=5434
DB_NAME=gas_db
DB_USER=gas_user
DB_PASSWORD=password
```

2. **Database Setup**:
```bash
# Initialize the gas database table
docker exec -i gasdb psql -U gas_user -d gas_db < init/init.sql
```

### Deployment

1. **Start Services**:
```bash
docker compose up -d
```

2. **Access Airflow**:
- URL: http://localhost:8080
- Username: `airflow`
- Password: `airflow`

3. **Enable Pipeline**:
- Navigate to DAGs section
- Find `fuel_data_pipeline`
- Toggle to enable
- Optionally trigger manually for testing

## Database Schema

The `fuel_prices` table stores:
- `id`: Primary key (auto-increment)
- `city`: City name
- `gasoline`: Regular gas price
- `midGrade`: Mid-grade gas price
- `premium`: Premium gas price
- `diesel`: Diesel price
- `state`: US state abbreviation
- `collected_at`: Timestamp of data collection

## Configuration Options

### Customization

- **Target State**: Change `TARGET_STATE` in `dags/gas_price_pipeline.py`
- **Schedule**: Modify `schedule` parameter in DAG definition
- **API Endpoint**: Update `api_endpoint` URL if needed

### Environment Variables

- `FUEL_API_KEY`: CollectAPI authentication key
- `DB_HOST`: Database host (default: gasdb)
- `DB_PORT`: Database port (default: 5434)
- `DB_NAME`: Database name (default: gas_db)
- `DB_USER`: Database username (default: gas_user)
- `DB_PASSWORD`: Database password (default: password)

## Monitoring and Maintenance

### Airflow Web Interface
- Monitor DAG runs and task status
- View execution logs
- Track scheduling and performance

### Database Queries
```sql
-- View latest gas prices
SELECT * FROM fuel_prices 
ORDER BY collected_at DESC 
LIMIT 10;

-- Average prices by city
SELECT city, AVG(gasoline) as avg_gasoline
FROM fuel_prices 
GROUP BY city;
```

### Logs
```bash
# View Airflow logs
docker compose logs airflow

# View specific task logs
docker exec airflow airflow tasks logs fuel_data_pipeline fetch_gas_data
```

## Troubleshooting

### Common Issues

1. **DAG Not Appearing**
   - Check DAG file syntax
   - Verify imports are correct for Airflow version
   - Restart Airflow container

2. **API Failures**
   - Verify API key is valid
   - Check API rate limits
   - Review network connectivity

3. **Database Connection Issues**
   - Ensure PostgreSQL container is running
   - Verify connection parameters
   - Check database table exists

### Reset Environment
```bash
# Stop all services
docker compose down

# Remove volumes (WARNING: deletes all data)
docker volume rm gas_assignment_postgres-db-volume gas_assignment_gas-db-volume

# Restart fresh
docker compose up -d
```

## Project Structure

```
gas_assignment/
├── dags/
│   └── gas_price_pipeline.py    # Main DAG definition
├── init/
│   └── init.sql               # Database schema
├── .env                      # Environment variables
├── docker-compose.yaml         # Container orchestration
├── pyproject.toml            # Python dependencies
└── README.md                 # This file
```

## Dependencies

- **Apache Airflow** 2.9.2
- **PostgreSQL** 16
- **Python** 3.12+
- **pandas**: Data manipulation
- **SQLAlchemy**: Database ORM
- **psycopg2**: PostgreSQL adapter
- **python-dotenv**: Environment variable management
- **requests**: HTTP client for API calls

## Security Considerations

- API keys stored in environment variables (not in code)
- Database credentials isolated in Docker network
- No sensitive data in version control
- Regular security updates for base images
