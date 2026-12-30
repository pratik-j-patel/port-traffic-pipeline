# Spark plus the two packages that track_ships.py needs to run Python for each ship.
# These are the newest pandas and pyarrow for the Python in this image (3.10).
FROM apache/spark:4.2.1-scala2.13-java21-python3-ubuntu
USER root
RUN pip install --no-cache-dir pandas==2.3.3 pyarrow==25.0.1
# Hide a pandas "this will change in a future version" notice that Spark's own code triggers.
ENV PYTHONWARNINGS=ignore::FutureWarning
USER spark
