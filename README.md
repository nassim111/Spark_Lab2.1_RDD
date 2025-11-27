# Spark RDD Partitions Lab

## Prerequisites
- Docker installed and running on your system
- Project architecture must be maintained as provided in description.md

## Execution Steps

1. **Start Docker** and ensure all containers are running
2. **Navigate to the project root directory** in your terminal
3. **Run the following command** to execute the lab:

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/script/lab2_partitions.py
