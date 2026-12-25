FROM jupyter/pyspark-notebook:latest

WORKDIR /home/jovyan/work

ENV PYTHONPATH=/home/jovyan/work

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY jars/postgresql-42.7.15.jar /usr/local/spark/jars/postgresql-42.7.15.jar

COPY . .

RUN mkdir -p data/baseline data/updatefiles data/staging data/quarantine logs/spark-events
