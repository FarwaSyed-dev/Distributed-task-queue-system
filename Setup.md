# Setup Instructions


Before running the project, ensure the following software is installed:

 Python 3.10 or later
 Docker Desktop


# Install Python Dependencies

Install the required Python packages:

# powershell
pip install fastapi uvicorn redis pydantic prometheus_client


# Run Redis Using Docker

Pull the official Redis image:

docker pull redis


Start a Redis container:

docker run -d --name redis-server -p 6379:6379 redis


Verify that the container is running:

# run command on powershell 
docker ps


You should see a running container named:

redis-server


# Verify Redis Connectivity

Open Redis CLI inside the container:

# powersell 
docker exec -it redis-server redis-cli ping


Expected output:


PONG

This confirms Redis is running correctly.


Since Docker exposes Redis on port 6379, no additional configuration is required.


# Run the Application

Start the FastAPI server:

# powershell
python main.py


Expected output:

Starting worker...
Uvicorn running on http://0.0.0.0:8000


## 7. Access the Application

# Dashboard
http://localhost:8000

# Metrics Endpoint

http://localhost:8000/metrics

# Submit Tasks


POST http://localhost:8000/tasks

# Check Task Status


GET http://localhost:8000/tasks/{task_id}


# Managing the Redis Container

# Stop Redis


docker stop redis-server

### Start Redis Again

# Powersell
docker start redis-server


# Remove Redis Container

# Powershell
docker rm -f redis-server

# Shutdown

To stop the application:

# Press
CTRL + C


To stop Redis:

# POwershell
docker stop redis-server

## Troubleshooting

### Redis Connection Error

Ensure the Redis container is running:

# Run on powershell
docker ps


Restart Redis if necessary:

# powershell
docker restart redis-server

# Port Already in Use

If port 6379 is occupied, stop the conflicting service or change the Docker port mapping.

# Application Fails to Start

Verify all dependencies are installed

# Powershell
pip install fastapi uvicorn redis pydantic prometheus_client
