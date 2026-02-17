# Day-Ahead Electricity Market Data Engineering Project

## Project Overview

This project implements an **end-to-end data engineering pipeline** for processing and analyzing **Day-Ahead Electricity Market (DAM) data**. The dataset includes detailed market results such as bidding zones, buy/sell sides, assets, technology classifications, Market Clearing Prices (MCP), and traded volumes at a **15-minute Market Time Unit (MTU)** resolution.

To enhance analytical value, the electricity market data is **enriched with external weather data**, enabling a deeper understanding of price formation, supply–demand dynamics, and the impact of weather-dependent renewable generation. The pipeline handles data ingestion, cleaning, validation, transformation, and dataset integration, resulting in an analytics-ready data model optimized for time-series analysis.

The project is designed with **scalability and extensibility** in mind, allowing future integration of larger datasets, including electricity market data from multiple countries. The final dataset supports **market monitoring, forecasting, and data-driven decision-making** in modern electricity markets.

## Tech Stack

- **PostgreSQL** – Primary data storage and analytics-ready database  
- **Apache Airflow** – Workflow orchestration and scheduling of data pipelines  
- **Python** – Data ingestion, transformation, and integration logic  
- **Docker** – Containerization for consistent and reproducible environments  
- **Virtual Machine (VM)** – Infrastructure for deployment and execution  
- **Metabase** – Business intelligence and data visualization for analytics and reporting  

## Data Sources

- **Electricity Market Data**  
  Day-Ahead Market (DAM) results including prices, traded volumes, bidding zones, asset classifications, and delivery time units at 15-minute resolution.

- **Weather Data**  
  External meteorological data such as temperature, wind speed, and solar-related indicators, aligned temporally and geographically with market data.

## Architecture

The pipeline follows a modular and scalable architecture:
- Data ingestion and processing are implemented in **Python** and orchestrated by **Apache Airflow**
- Data cleaning, validation, and integration ensure consistency across sources
- Processed data is stored in **PostgreSQL** using an analytics-optimized schema
- **Docker** is used to ensure reproducible environments across development and deployment
- The system is deployed and executed on a **Virtual Machine**
- **Metabase** connects to PostgreSQL to provide dashboards and analytical insights

## Future Improvements

- Integrate **electricity market data from additional countries** for cross-border analysis  
- Support **larger datasets and higher data frequency**  
- Add **real-time or near-real-time ingestion**  
- Implement **machine learning models** for price and demand forecasting  
- Expand analytics with additional dashboards and KPIs  
- Enhance monitoring, logging, and alerting for pipeline reliability
