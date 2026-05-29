# Task 3

This project implements a Distributed Task Queue using Python, Redis Streams, FastAPI, and Prometheus.

Features:
 Priority-based task execution (HIGH, NORMAL, LOW)
 Task dependency management
 Worker heartbeat monitoring
 Failure handling and retry mechanism
 Monitoring dashboard
 Prometheus metrics integration

# Technologies Used

 Python 3.10+
 FastAPI
 Redis Streams
 Prometheus Client
 Uvicorn
 Pydantic

# Project Architecture

Client → FastAPI API → Redis Streams → Workers → Task Results

# Running the Project

# Install Dependencies

# bash
pip install fastapi uvicorn redis pydantic prometheus_client