# Earthquake Data Pipeline

An end-to-end data engineering portfolio project built with **Microsoft Fabric**. The pipeline ingests earthquake events from the **USGS FDSN API**, transforms the data with PySpark, and prepares curated tables for analytics.

## Architecture

```text
USGS FDSN API
     |
     v
Bronze - raw API response in the Fabric Lakehouse
     |
     v
Silver - parsed, typed and validated earthquake events
     |
     v
Gold - enriched events with country and significance categories
     |
     v
Semantic model / report
```

A Fabric Data Factory pipeline orchestrates the Bronze, Silver and Gold notebooks in sequence.

## What it does

- Retrieves earthquake event data from the USGS API.
- Stores the raw response in the Lakehouse Files area.
- Uses PySpark to extract event attributes and convert epoch timestamps.
- Produces a structured Silver table with event identifiers, coordinates, magnitude, place and timestamps.
- Enriches Gold data with country codes derived from coordinates and significance categories.
- Includes a semantic model and report definitions for analytical consumption.

## Technology

- Microsoft Fabric Lakehouse
- Fabric Notebooks
- PySpark
- Fabric Data Factory
- USGS FDSN API
- Git and GitHub

## Repository structure

The repository contains the Fabric notebook definitions, pipeline configuration, and semantic model/report artifacts.

## Notes

This repository documents the implementation artifacts. To reproduce it in another Fabric workspace, review the workspace-specific references and configure the required connections and pipeline parameters for that environment.
