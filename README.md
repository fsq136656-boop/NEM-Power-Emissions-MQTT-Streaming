NEM Power Emissions MQTT Streaming Project

Overview
This project implements a real-time data engineering pipeline for processing, streaming, and visualizing electricity generation and emissions data from the Australian National Electricity Market (NEM). The workflow includes data acquisition, preprocessing, transformation into a long-format timeseries structure, MQTT-based message streaming, and interactive visualization using Streamlit. The project demonstrates a complete end-to-end system suitable for real-time monitoring, analytics, and educational data-engineering use cases.

Project Components
Before MQTT.ipynb
Contains data loading, cleaning, reshaping into time-series format, and generation and facility metadata preparation. Produces the processed CSV files used by the streaming script.

MQTT3.py
Implements an MQTT publisher that streams electricity and emissions data at configurable intervals. Converts processed data rows into structured JSON messages for real-time consumption.

Processed datasets
facilities_catalog_raw.csv
timeseries_ALL_units_full_wide.csv
timeseries_ALL_units_full_wide_clean.csv
units_catalog_expanded.csv
These files contain cleaned, normalized, and expanded metadata and timeseries values.

COMP5339 ASM2 Report.pdf
Documentation of the end-to-end pipeline, design decisions, system architecture, evaluation, and technical discussion.

Pipeline Summary

Data Preparation

Load NEM electricity generation and emissions datasets

Clean raw facility metadata

Convert wide-format timeseries into long-format streaming-ready structure

Validate timestamps, unit types, facility IDs, and emission factors

MQTT Streaming

Publish JSON messages containing unit-level generation and emissions

Support configurable streaming frequency and sequence control

Designed for integration with real-time dashboards and subscribers

Visualization

Streamlit dashboard (prototype) for analyzing emissions, generation trends, and facility statistics

Provides real-time or batch visualization depending on data source

Objectives
The project demonstrates essential real-time data engineering concepts

Data ingestion and cleaning

Timeseries transformation

MQTT-based streaming

Real-time visualization

Modular and reproducible pipeline
It can be extended to support anomaly detection, forecasting models, or operational monitoring.

How to Use

Run Before MQTT.ipynb to generate the processed CSV files.

Start the MQTT streaming by executing

python MQTT3.py

Connect any MQTT subscriber or dashboard to the corresponding broker and topic.

Author
Shiqi Fang
